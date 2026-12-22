"""Observational wrappers over unchanged SignalStore and Paper trading algorithms."""
from copy import deepcopy
from dataclasses import asdict
import hashlib
import json
import threading
import time

from signal_engine import SignalStore
from paper_sessions import SessionPaperEngine, summary, store_state, restore_store
from evaluation_storage import EvaluationStore, STRATEGY_VERSION
from evaluation_service import EvaluationService, feature_snapshot, identity, finite


class ObservedSignalStore(SignalStore):
    def __init__(self,config,owner):
        super().__init__(config);self.owner=owner;self.first={}

    def update(self,evaluation,now):
        owner=self.owner
        with owner.evaluation_scope:
            before=self.event_count
            state=super().update(evaluation,now)
            try:
                market=state['market'];run=owner.store.session_id
                key=market;previous=self.first.get(key)
                pending=state.get('pending_signal')
                if pending in ('BUY','SELL'):
                    if not previous or previous['side']!=pending or previous['at']!=state['pending_since']:
                        self.first[key]=dict(at=state['pending_since'],price=state.get('price'),side=pending)
                    self.first[key]['count']=state['confirmation_count']
                if self.event_count>before:
                    event=self.history()[-1]
                    first={**previous,'count':previous['count']+1} if previous and previous['side']==event['new_signal'] else None
                    if not first and state.get('confirmation_required')==1 and event['new_signal'] in ('BUY','SELL'):
                        first=dict(at=now,price=state.get('price'),side=event['new_signal'],count=1)
                    with self._lock:
                        self._current[market]['strategy_version']=STRATEGY_VERSION
                        self._events[-1]['strategy_version']=STRATEGY_VERSION
                    enriched={**state,'scanner_rank':owner.scanner_rank(market)}
                    owner.evaluation.on_transition(run,event,enriched,first)
                if not pending:self.first.pop(key,None)
                with self._lock:self._current[market]['strategy_version']=STRATEGY_VERSION
                state['strategy_version']=STRATEGY_VERSION
            except Exception:owner.evaluation.observation_errors+=1
            return state


class EvaluationPaperEngine(SessionPaperEngine):
    def __init__(self,*args,evaluation_store=None,**kwargs):
        self.evaluation=None;self.evaluation_scope=threading.RLock();self._equity_at={};self._entry_context={};self._entry_features={}
        super().__init__(*args,**kwargs)
        store=evaluation_store or EvaluationStore()
        self.evaluation=EvaluationService(store,self.quote_reader,self.evaluation_markets)
        known={s['run_id'] for s in store.query('summaries') if s.get('legacy_import_complete')}
        known.update(s['run_id'] for s in store.query('sessions') if s.get('source')=='live')
        # Import immutable legacy records once. Never overwrite live snapshots with legacy nulls.
        for doc in [*self._archives,self._document()]:
            if doc['run_id'] not in known:self.evaluation.import_document(doc)
        checkpoints=store.query('paper_state',self.store.session_id)
        if checkpoints:
            saved=checkpoints[-1]
            if saved['timestamp']>(self.store.account.last_update_at or 0):
                restore_store(self.store,saved['state']);self._active_markets=frozenset(self.store.account.positions)
                self._event_cursor=self.signals.store.event_count
        open_ids={p.entry_order_id for p in self.store.account.positions.values()}
        self._entry_features={r['id']:r for r in store.query('entry_snapshots',self.store.session_id) if r.get('id') in open_ids}
        equity=store.query('equity',self.store.session_id)
        if equity:self._equity_at[self.store.session_id]=equity[-1]['timestamp']
        # Main wires this adapter before starting the signal thread.
        self.signals.store=ObservedSignalStore(self.signals.config,self)
        self._event_cursor=0;self._session_event_floor=0
        self._retained_signals={k:v for k,v in self._retained_signals.items()}
        self._checkpoint()

    def evaluation_markets(self):
        scanner=getattr(self.signals,'scanner',None)
        manager=getattr(scanner,'market_manager',None)
        return manager.get_markets() if manager else []

    def scanner_rank(self,market):
        scanner=getattr(self.signals,'scanner',None)
        if scanner:return next((c.get('rank') for c in scanner.get_top_candidates() if c['market']==market),None)
        return None

    def features(self,market,state=None):
        values=dict(state or {});scanner=getattr(self.signals,'scanner',None)
        if scanner:
            data=scanner.get_market_features(market)
            if data:values.update(data['features'],trade_value_24h=data.get('trade_value_24h'))
        values['scanner_rank']=self.scanner_rank(market)
        return feature_snapshot(values)

    def _checkpoint(self):
        if self.evaluation is None:return super()._checkpoint()
        # Only snapshot bounded account state here. Disk/DB I/O is exclusively in the writer.
        with self._run_lock,self.store.lock:
            now=self.store.account.last_update_at or time.time();run=self.store.session_id
            a=self.store.account;config=asdict(self.config)
            self.evaluation.store.put('paper_state',run,dict(run_id=run,timestamp=now,state=store_state(self.store)))
            self.evaluation.store.put('sessions',run,{**summary(self,self.session_started_at),
                'source':'live','timestamp':self.session_started_at,'ending_cash':a.cash,'realized_pnl':a.realized_pnl,'unrealized_pnl':a.unrealized_pnl,
                'max_drawdown':a.max_drawdown,'config_snapshot':{'paper':config,'signal':asdict(self.signals.config)},
                'config_hash':hashlib.sha256(json.dumps({'paper':config,'signal':asdict(self.signals.config)},sort_keys=True).encode()).hexdigest()})
            self._saved_at=time.monotonic();self._saved_signature=(self.store.order_sequence,tuple(sorted(a.risk_halt_reasons)))

    def _entry(self,event,state,quote,now):
        before=self.store.order_sequence
        self._entry_context[event['market']]=(deepcopy(event),deepcopy(state or {}))
        super()._entry(event,state,quote,now)
        if self.store.order_sequence==before:return
        try:
            order=self.store.orders[-1];order['strategy_version']=STRATEGY_VERSION
            run=self.store.session_id;order['run_id']=run
            features=self.features(event['market'],state)
            opid=self.evaluation.update_opportunity(run,event,dict(entered=True,blocked_reason=[],entry_order_id=order['id'],
                confirmed_to_fill_change_pct=(order['fill_price']/event['price']-1)*100))
            with self.evaluation.lock:op=deepcopy(self.evaluation.active.get(opid,{}))
            snapshot={**features,**order,'run_id':run,'timestamp':now,'opportunity_id':opid,
                'first_condition_price':op.get('first_condition_price'),'confirmed_signal_price':event.get('price'),
                'confirmation_required':state.get('confirmation_required'),'confirmation_count':op.get('confirmation_count'),
                'pending_since':op.get('first_condition_at'),'simulated_slippage':order.get('simulated_slippage_cost'),
                'feature_observed_at':time.time()}
            self.evaluation.store.put('orders',order['id'],dict(order,timestamp=now,opportunity_id=opid))
            snapshot['confirmation_latency_ms']=op.get('confirmation_latency_ms')
            snapshot['confirmation_price_change_pct']=op.get('confirmation_price_change_pct')
            self._entry_features[order['id']]=snapshot
            self.evaluation.store.put('entry_snapshots',order['id'],snapshot)
        except Exception:self.evaluation.observation_errors+=1

    def _blocked_entry(self,market,event_id,reasons,now):
        super()._blocked_entry(market,event_id,reasons,now)
        try:
            event,state=self._entry_context.get(market,({},{}));run=self.store.session_id
            if event.get('event_id')!=event_id:return
            opid=self.evaluation.update_opportunity(run,event,dict(entered=False,blocked_reason=list(reasons)))
            self.evaluation.store.put('blocked',f'{run}:{event["timestamp"]}:{event_id}',
                dict(run_id=run,timestamp=now,market=market,opportunity_id=opid,signal_event_id=event_id,
                     blocked_reason=list(reasons),**self.features(market,state)))
        except Exception:self.evaluation.observation_errors+=1

    def _exit(self,market,quote,now):
        p=self.store.account.positions.get(market)
        if not p or not p.pending_exit:return super()._exit(market,quote,now)
        before=self.store.order_sequence;position=deepcopy(p)
        state=self.signals.store.get(market) or {}
        super()._exit(market,quote,now)
        if self.store.order_sequence==before:return
        try:
            order=self.store.orders[-1];trade=self.store.closed_trades[-1];run=self.store.session_id
            order.update(strategy_version=STRATEGY_VERSION,run_id=run);trade.update(strategy_version=STRATEGY_VERSION,run_id=run)
            entry=next((o for o in self.store.orders if o['id']==position.entry_order_id),{})
            mfe=max(0.,(position.highest_price_since_entry-position.average_entry_price)/position.average_entry_price)
            mae=min(0.,(position.lowest_price_since_entry-position.average_entry_price)/position.average_entry_price)
            metrics=dict(mfe_pct=mfe*100,mae_pct=mae*100,mfe_krw=mfe*position.average_entry_price*position.quantity,
                mae_krw=mae*position.average_entry_price*position.quantity,highest_price=position.highest_price_since_entry,
                lowest_price=position.lowest_price_since_entry,simulated_slippage=entry.get('simulated_slippage_cost',0)+order.get('simulated_slippage_cost',0))
            self.evaluation.insights.on_stop_loss(trade)
            features=self.features(market,state)
            self.evaluation.store.put('orders',order['id'],dict(order,timestamp=now))
            self.evaluation.store.put('exit_snapshots',trade['trade_id'],dict(features,**metrics,run_id=run,market=market,timestamp=now,
                exit_at=now,exit_reason=trade['exit_reason'],reference_bid=order['reference_price'],fill_price=order['fill_price'],
                current_signal=state.get('signal'),gross_pnl=trade['gross_pnl'],net_pnl=trade['net_pnl'],net_pnl_pct=trade['net_pnl_pct'],
                entry_fee=trade['entry_fee'],exit_fee=trade['exit_fee'],total_fee=trade['total_fee'],holding_seconds=trade['holding_seconds']))
            # Entry feature values are linked by order ID; the writer preserves a durable standalone trade row.
            entry_features=self._entry_features.pop(position.entry_order_id,{})
            self.evaluation.store.put('trades',trade['trade_id'],dict(trade,**metrics,timestamp=now,signal='BUY',
                scanner_rank=entry_features.get('scanner_rank'),scanner_score=entry_features.get('scanner_score'),
                confirmation_latency_ms=entry_features.get('confirmation_latency_ms'),
                confidence=position.entry_confidence,directional_score=position.entry_signal_score,entry_snapshot_id=position.entry_order_id))
        except Exception:self.evaluation.observation_errors+=1

    def run_once(self,now=None):
        super().run_once(now)
        if self.config.TRADING_MODE!='PAPER':return
        try:
            with self._run_lock,self.store.lock:
                at=self.store.account.last_update_at;run=self.store.session_id
                if at-self._equity_at.get(run,-float('inf'))<self.evaluation.store.config.EVALUATION_EQUITY_SAMPLE_SECONDS:return
                self._equity_at[run]=at;a=self.store.account
                self.evaluation.store.put('equity',f'{run}:{at}',dict(run_id=run,timestamp=at,cash=a.cash,
                    position_value=sum(p.market_value for p in a.positions.values()),equity=a.equity,realized_pnl=a.realized_pnl,
                    unrealized_pnl=a.unrealized_pnl,drawdown=a.drawdown,open_positions=len(a.positions)))
        except Exception:self.evaluation.observation_errors+=1

    def new_session(self,expected_run_id,now=None,**kwargs):
        with self.evaluation_scope:
            old=summary(self,self.session_started_at,ended_at=now or time.time())
            result=super().new_session(expected_run_id,now,**kwargs)
            self.evaluation.store.put('sessions',old['run_id'],dict(old,timestamp=old['started_at']))
            self._checkpoint();result['strategy_version']=STRATEGY_VERSION
            return result

    def session(self,run_id=None):
        return dict(super().session(run_id),strategy_version=STRATEGY_VERSION)

    def sessions(self):
        result=super().sessions()
        for s in result['sessions']:s['strategy_version']=STRATEGY_VERSION
        return result

    def start(self):
        super().start();self.evaluation.start()

    def stop(self):
        super().stop()
        if self.evaluation:self.evaluation.close()
