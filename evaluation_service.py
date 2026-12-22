"""Evaluation observations and aggregate projections; never influences trading decisions."""
from collections import defaultdict
from copy import deepcopy
import hashlib
import json
import math
import threading
import time

from evaluation_storage import STRATEGY_VERSION

HORIZONS=(1,5,15,30,60)
FEATURES=('scanner_rank','scanner_score','directional_score','confidence','change_1m','change_5m',
    'volume_ratio_1m','volume_ratio_5m','trade_value_ratio_1m','trade_value_ratio_5m','trade_frequency_1m',
    'buy_trade_ratio','orderbook_imbalance','spread','realized_volatility','trade_value_24h','stop_loss','take_profit',
    'confirmation_required','confirmation_count','pending_since')

def finite(v):return isinstance(v,(int,float)) and not isinstance(v,bool) and math.isfinite(v)
def avg(values):
    values=[v for v in values if finite(v)]
    return sum(values)/len(values) if values else None

def identity(run,event):
    return hashlib.sha256(f'{run}:{event["timestamp"]!r}:{event["event_id"]}:{event["market"]}'.encode()).hexdigest()[:32]

def feature_snapshot(state):return {key:state.get(key) for key in FEATURES}

def trade_metrics(rows):
    wins=[r['net_pnl'] for r in rows if (r.get('net_pnl') or 0)>0]
    losses=[r['net_pnl'] for r in rows if (r.get('net_pnl') or 0)<0]
    return dict(trade_count=len(rows),wins=len(wins),losses=len(losses),win_rate=len(wins)/len(rows) if rows else None,
        gross_pnl=sum(r.get('gross_pnl') or 0 for r in rows),fees=sum(r.get('total_fee') or 0 for r in rows),
        simulated_slippage=sum(r.get('simulated_slippage') or 0 for r in rows),
        net_pnl=sum(r.get('net_pnl') or 0 for r in rows),avg_win=avg(wins),avg_loss=avg(losses),
        profit_factor=sum(wins)/-sum(losses) if losses else None,expectancy=avg([r.get('net_pnl') for r in rows]),
        avg_holding_seconds=avg([r.get('holding_seconds') for r in rows]),
        avg_mfe=avg([r.get('mfe_pct') for r in rows]),avg_mae=avg([r.get('mae_pct') for r in rows]),
        gross_positive_net_negative_count=sum(1 for r in rows if (r.get('gross_pnl') or 0)>0 and (r.get('net_pnl') or 0)<=0))

def bucket(value,kind):
    if not finite(value):return 'UNKNOWN'
    if kind=='confidence':return '60~70' if 60<=value<70 else '70~80' if 70<=value<80 else '80~90' if 80<=value<90 else '90~100' if 90<=value<=100 else 'OTHER'
    if kind=='direction':
        value=abs(value)
        return '40~50' if 40<=value<50 else '50~60' if 50<=value<60 else '60~70' if 60<=value<70 else '70+' if value>=70 else 'OTHER'
    if kind=='rank':return '1~5' if 1<=value<=5 else '6~10' if 6<=value<=10 else '11~20' if 11<=value<=20 else 'OTHER'
    if kind=='confirmation':return '<1s' if value<1000 else '1~2s' if value<2000 else '2~3s' if value<3000 else '3s+'


class EvaluationService:
    def __init__(self,store,quote_reader=None,market_reader=None):
        self.store=store;self.quote_reader=quote_reader;self.lock=threading.RLock()
        self.active={};self.observation_errors=0;self._stop=threading.Event();self._thread=None
        self._cache={};self._cache_lock=threading.Lock()
        # Never backfill horizons over an unobserved process interruption.
        for row in store.iter_records('opportunities'):
            if row.get('outcome_status')=='PENDING':
                row.update(outcome_status='INTERRUPTED')
                for h in HORIZONS:
                    if row.get(f'return_{h}m') is None:row[f'outcome_{h}m_status']='INTERRUPTED'
                store.put('opportunities',row['opportunity_id'],row)
                if store.queue.qsize()>store.config.EVALUATION_QUEUE_SIZE//2:store.flush()

        from evaluation_insights import EvaluationInsights
        self.insights=EvaluationInsights(self,market_reader)

    def start(self):
        if self._thread:return
        self._thread=threading.Thread(target=self._loop,name='evaluation-outcomes',daemon=True);self._thread.start()

    def _loop(self):
        while not self._stop.wait(1):
            try:self.observe_outcomes(time.time())
            except Exception:self.observation_errors+=1

    def close(self):
        self._stop.set()
        if self._thread:self._thread.join(5)
        with self.lock:
            for row in self.active.values():
                patch=dict(outcome_status='INTERRUPTED')
                for h in HORIZONS:
                    if row.get(f'return_{h}m') is None:patch[f'outcome_{h}m_status']='INTERRUPTED'
                self.store.put('opportunities',row['opportunity_id'],{**row,**patch})
                if self.store.queue.qsize()>self.store.config.EVALUATION_QUEUE_SIZE//2:self.store.flush()
            self.active.clear()
        self.insights.close()
        self.store.close()

    def on_transition(self,run,event,state,first=None):
        opid=identity(run,event);first=first or {}
        timing=dict(first_condition_at=first.get('at'),first_condition_price=first.get('price'),confirmed_at=event['timestamp'],
                    confirmed_price=event.get('price'),confirmation_latency_ms=None,confirmation_price_change_pct=None)
        if finite(timing['first_condition_at']):timing['confirmation_latency_ms']=(event['timestamp']-timing['first_condition_at'])*1000
        if finite(timing['first_condition_price']) and timing['first_condition_price']>0:
            timing['confirmation_price_change_pct']=(event['price']/timing['first_condition_price']-1)*100
        record={**event,**feature_snapshot(state),**timing,'timestamp':event['timestamp'],'run_id':run,'signal':event['new_signal'],
                'confirmation_count':first.get('count') if event['new_signal'] in ('BUY','SELL') else state.get('confirmation_count'),
                'pending_since':first.get('at')}
        self.store.put('signals',opid,record)
        if event['new_signal'] not in ('BUY','SELL'):return
        row={**record,'opportunity_id':opid,'price':event['price'],'entered':False,'blocked_reason':[],
             'outcome_status':'PENDING','source':'live','sell_semantics':'bearish_avoid_entry_or_exit_candidate' if event['new_signal']=='SELL' else None}
        for h in HORIZONS:row.update({f'return_{h}m':None,f'price_{h}m':None,f'observed_at_{h}m':None,f'outcome_{h}m_status':'PENDING'})
        for h in (5,15,60):row.update({f'max_return_{h}m':None,f'min_return_{h}m':None})
        self.insights.attach_benchmark(row)
        with self.lock:
            if len(self.active)>=self.store.config.EVALUATION_MAX_ACTIVE_OPPORTUNITIES:
                row['outcome_status']='CAPACITY_EXCEEDED';self.store.dropped_records+=1
            else:self.active[opid]=row
        self.store.put('opportunities',opid,row)

    def update_opportunity(self,run,event,patch):
        opid=identity(run,event)
        with self.lock:
            if opid in self.active:self.active[opid].update(deepcopy(patch))
        self.store.put('opportunities',opid,dict(opportunity_id=opid,run_id=run,timestamp=event['timestamp'],market=event['market'],**patch))
        return opid

    def observe_outcomes(self,now):
        if not self.quote_reader:return
        self.insights.capture_market(now)
        self.insights.observe_post_exits(now)
        with self.lock:rows=[deepcopy(r) for r in self.active.values()]
        quotes={m:self.quote_reader(m) or {} for m in {r['market'] for r in rows}}
        for row in rows:
            q=quotes[row['market']];price=q.get('price');at=q.get('last_price_at');patch={}
            for h in HORIZONS:
                if row.get(f'outcome_{h}m_status')!='PENDING':continue
                target=row['timestamp']+h*60;deadline=target+self.store.config.EVALUATION_FORWARD_MAX_DELAY_SECONDS
                if now<target:continue
                if finite(price) and price>0 and finite(at) and target<=at<=min(now+1,deadline) and row['price']>0:
                    patch.update({f'return_{h}m':(price/row['price']-1)*100,f'price_{h}m':price,f'observed_at_{h}m':at,f'outcome_{h}m_status':'COMPLETE'})
                elif now>deadline:patch[f'outcome_{h}m_status']='MISSED'
            if not patch:continue
            self.insights.benchmark_outcome(row,patch)
            with self.lock:
                current=self.active.get(row['opportunity_id'])
                if current is None:continue
                current.update(patch)
                if all(current[f'outcome_{h}m_status']!='PENDING' for h in HORIZONS):
                    current['outcome_status']='COMPLETE' if all(current.get(f'return_{h}m') is not None for h in HORIZONS) else 'PARTIAL'
                    patch['outcome_status']=current['outcome_status'];self.active.pop(row['opportunity_id'])
            self.store.put('opportunities',row['opportunity_id'],dict(run_id=row['run_id'],timestamp=row['timestamp'],market=row['market'],opportunity_id=row['opportunity_id'],**patch))

    def import_document(self,doc):
        if doc.get('mode')!='PAPER' or doc.get('real_order') is not False:raise ValueError('Only PAPER data may be imported')
        run=doc['run_id'];version=doc.get('strategy_version',STRATEGY_VERSION)
        account=doc.get('account',{});config=doc.get('configuration')
        session={k:deepcopy(v) for k,v in doc.items() if k not in ('_store','orders','trades','signal_history','equity','source_export','positions','paper_status')}
        session.update(run_id=run,timestamp=doc['started_at'],ending_cash=account.get('cash'),realized_pnl=account.get('realized_pnl'),
            unrealized_pnl=account.get('unrealized_pnl'),config_snapshot=config,config_hash=hashlib.sha256(json.dumps(config,sort_keys=True).encode()).hexdigest() if config else None)
        self.store.put('sessions',run,session,version)
        orders={o['id']:o for o in doc.get('orders',{}).get('orders',[])}
        for order in orders.values():
            self.store.put('orders',order['id'],dict(order,run_id=run,timestamp=order['filled_at']),version)
            if order.get('side')=='BUY':
                self.store.put('entry_snapshots',order['id'],{**{k:None for k in FEATURES},**order,'run_id':run,
                    'timestamp':order['filled_at'],'source':'legacy_import','first_condition_price':None,'confirmed_signal_price':None},version)
        for trade in doc.get('trades',{}).get('trades',[]):
            entry=orders.get(trade.get('entry_order_id'),{});exit=orders.get(trade.get('exit_order_id'),{})
            row={**trade,**{k:None for k in FEATURES if k not in trade},'run_id':run,'timestamp':trade['exit_time'],
                 'signal':'BUY','confidence':trade.get('entry_signal',{}).get('confidence'),
                 'directional_score':trade.get('entry_signal',{}).get('directional_score'),
                 'mfe_pct':trade.get('max_favorable_excursion')*100 if finite(trade.get('max_favorable_excursion')) else None,
                 'mae_pct':trade.get('max_adverse_excursion')*100 if finite(trade.get('max_adverse_excursion')) else None,
                 'highest_price':None,'lowest_price':None,'source':'legacy_import'}
            for side in ('mfe','mae'):row[side+'_krw']=row[side+'_pct']/100*trade['entry_price']*trade['quantity'] if finite(row[side+'_pct']) else None
            row['simulated_slippage']=sum(o.get('simulated_slippage_cost',0) for o in (entry,exit)) if entry and exit else None
            self.store.put('trades',trade['trade_id'],row,version)
            self.store.put('exit_snapshots',trade['trade_id'],{**{k:None for k in FEATURES},**trade,'run_id':run,
                'timestamp':trade['exit_time'],'exit_at':trade['exit_time'],'reference_bid':exit.get('reference_price'),
                'fill_price':trade.get('exit_price'),'current_signal':None,'source':'legacy_import'},version)
        for event in doc.get('signal_history',[]):
            opid=identity(run,event)
            row={**{k:None for k in FEATURES},**event,'run_id':run,'signal':event['new_signal'],'source':'legacy_import'}
            self.store.put('signals',opid,row,version)
            if event['new_signal'] in ('BUY','SELL'):
                matches=[o for o in orders.values() if o.get('signal_event_id')==event['event_id'] and o.get('requested_at')==event['timestamp'] and o.get('market')==event['market']]
                opportunity={**row,'opportunity_id':opid,'entered':bool(matches),'blocked_reason':[],
                    'outcome_status':'NOT_OBSERVED',**{f'return_{h}m':None for h in HORIZONS}}
                self.store.put('opportunities',opid,opportunity,version)
            if self.store.queue.qsize()>self.store.config.EVALUATION_QUEUE_SIZE//2:self.store.flush()
        for i,b in enumerate(doc.get('_store',{}).get('blocked',[])):
            self.store.put('blocked',f'{run}:{b["timestamp"]}:{b["event_id"]}:{i}',dict(b,run_id=run,blocked_reason=b.get('reasons'),source='legacy_import'),version)
        previous=None
        for point in doc.get('equity',{}).get('points',[]):
            if previous is not None and point['timestamp']-previous<self.store.config.EVALUATION_EQUITY_SAMPLE_SECONDS:continue
            previous=point['timestamp'];self.store.put('equity',f'{run}:{previous}',dict(point,run_id=run,source='legacy_import'),version)
        self.store.flush()
        self.store.put('summaries','import:'+run,dict(run_id=run,timestamp=time.time(),legacy_import_complete=True),version)
        self.store.flush()

    def analysis(self,run=None,version=STRATEGY_VERSION):
        key=(run,version)
        with self._cache_lock:
            saved=self._cache.get(key)
            if saved and time.monotonic()-saved[0]<10:return deepcopy(saved[1])
            total=Aggregate();groups={k:defaultdict(Aggregate) for k in ('market','confidence','direction','rank','exit-reason','confirmation')}
            fields={'market':'market','confidence':'confidence','direction':'directional_score','rank':'scanner_rank','exit-reason':'exit_reason','confirmation':'confirmation_latency_ms'}
            for collection,is_trade in (('trades',True),('opportunities',False)):
                for row in self.store.iter_records(collection,run,version):
                    total.add(row,is_trade)
                    for kind,field in fields.items():
                        if kind=='exit-reason' and not is_trade:continue
                        label=str(row.get(field) or 'UNKNOWN') if kind in ('market','exit-reason') else bucket(row.get(field),kind)
                        groups[kind][(label,row.get('signal','BUY'))].add(row,is_trade)
            for saved in self.store.iter_records('summaries',run,version):
                if saved.get('summary_kind')!='opportunity_rollup':continue
                accumulator=total if saved['group']=='total' else groups[saved['group']][(saved['bucket'],saved['signal'])]
                accumulator.merge(saved['accumulator'])
            sessions=self.store.query('sessions',run,version)
            summary=total.result()
            summary.update(strategy_version=version,run_id=run,session_count=len(sessions),
                max_drawdown=max([abs(s.get('max_drawdown') or s.get('performance',{}).get('max_drawdown') or 0) for s in sessions],default=0),mode='PAPER',real_order=False)
            summary['forward_return']={side:{f'return_{h}m':total.mean(f'{side}_return_{h}m') for h in HORIZONS} for side in ('BUY','SELL')}
            summary['forward_samples']={side:{f'return_{h}m':total.counts.get(f'{side}_return_{h}m',0) for h in HORIZONS} for side in ('BUY','SELL')}
            result={'summary':summary}
            for kind,buckets in groups.items():
                result['by-'+kind]=[dict(bucket=label,signal=side,**acc.result()) for (label,side),acc in sorted(buckets.items())]
            if len(self._cache)>=32:self._cache.pop(next(iter(self._cache)))
            self._cache[key]=(time.monotonic(),result)
            return deepcopy(result)


class Aggregate:
    """Streaming aggregation keeps memory bounded as evaluation records accumulate."""
    def __init__(self):
        self.sums=defaultdict(float);self.counts=defaultdict(int);self.trades=0;self.signals=0;self.wins=0;self.losses=0;self.cost_losses=0
    def value(self,key,value):
        if finite(value):self.sums[key]+=value;self.counts[key]+=1
    def mean(self,key):return self.sums[key]/self.counts[key] if self.counts[key] else None
    def add(self,row,is_trade):
        if is_trade:
            self.trades+=1;net=row.get('net_pnl') or 0
            if net>0:self.wins+=1;self.value('win',net)
            if net<0:self.losses+=1;self.value('loss',net)
            if (row.get('gross_pnl') or 0)>0 and net<=0:self.cost_losses+=1
            for key in ('gross_pnl','net_pnl','total_fee','simulated_slippage','holding_seconds','mfe_pct','mae_pct'):self.value(key,row.get(key))
        else:
            self.signals+=1
            for key in ('confirmation_latency_ms','confirmation_price_change_pct','confirmed_to_fill_change_pct'):self.value(key,row.get(key))
            for h in HORIZONS:
                self.value(f'return_{h}m',row.get(f'return_{h}m'));self.value(f'{row.get("signal")}_return_{h}m',row.get(f'return_{h}m'))
    def dump(self):
        return dict(sums=dict(self.sums),counts=dict(self.counts),trades=self.trades,signals=self.signals,wins=self.wins,losses=self.losses,cost_losses=self.cost_losses)
    def merge(self,saved):
        for k,v in saved['sums'].items():self.sums[k]+=v
        for k,v in saved['counts'].items():self.counts[k]+=v
        for k in ('trades','signals','wins','losses','cost_losses'):setattr(self,k,getattr(self,k)+saved[k])
    def result(self):
        return dict(trade_count=self.trades,signal_count=self.signals,wins=self.wins,losses=self.losses,
            win_rate=self.wins/self.trades if self.trades else None,gross_pnl=self.sums['gross_pnl'],fees=self.sums['total_fee'],
            simulated_slippage=self.sums['simulated_slippage'],net_pnl=self.sums['net_pnl'],avg_win=self.mean('win'),avg_loss=self.mean('loss'),
            profit_factor=self.sums['win']/-self.sums['loss'] if self.sums['loss'] else None,expectancy=self.mean('net_pnl'),
            avg_holding_seconds=self.mean('holding_seconds'),avg_mfe=self.mean('mfe_pct'),avg_mae=self.mean('mae_pct'),
            gross_positive_net_negative_count=self.cost_losses,avg_confirmation_latency_ms=self.mean('confirmation_latency_ms'),
            avg_confirmation_price_change_pct=self.mean('confirmation_price_change_pct'),avg_confirmed_to_fill_change_pct=self.mean('confirmed_to_fill_change_pct'),
            forward_return={f'return_{h}m':self.mean(f'return_{h}m') for h in HORIZONS})
