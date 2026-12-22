"""Read-only PAPER evaluation endpoints and secret-free, formula-safe CSV exports."""
import csv
import io
import json
from fastapi import HTTPException, Query
from fastapi.responses import Response, StreamingResponse
from evaluation_storage import STRATEGY_VERSION


def session_metrics(row):
    """Read-only aliases/units of existing account metrics; never rewrite history."""
    cash, equity = row.get('initial_cash'), row.get('ending_equity')
    drawdown = row.get('max_drawdown', row.get('performance', {}).get('max_drawdown'))
    return dict(row, net_pnl_krw=row.get('net_pnl'),
        net_return_pct=(equity / cash - 1) * 100 if cash and equity is not None else None,
        max_drawdown_pct=drawdown * 100 if drawdown is not None else None)


def register_evaluation_routes(app,reader):
    def service():
        engine=reader()
        if engine is None or engine.config.TRADING_MODE!='PAPER' or not getattr(engine,'evaluation',None):
            raise HTTPException(503,'Paper evaluation is not enabled')
        return engine.evaluation

    @app.get('/api/evaluation/storage')
    def storage():
        svc=service();return dict(svc.store.storage(),observation_errors=svc.observation_errors,active_opportunities=len(svc.active),mode='PAPER',real_order=False)

    @app.get('/api/evaluation/insights')
    def insights(run_id:str|None=None,strategy_version:str=STRATEGY_VERSION):
        return service().insights.analysis(run_id,strategy_version)

    @app.get('/api/evaluation/episodes')
    def episode_records(run_id:str|None=None,strategy_version:str=STRATEGY_VERSION,
                        limit:int=Query(100,ge=1,le=1000),offset:int=Query(0,ge=0)):
        from itertools import islice
        from evaluation_insights import episodes
        svc=service();gap=svc.store.config.EVALUATION_EPISODE_GAP_SECONDS
        rows=episodes(svc.store.iter_records('opportunities',run_id,strategy_version),gap)
        return dict(records=list(islice(rows,offset,offset+limit)),episode_gap_seconds=gap,
                    strategy_version=strategy_version,run_id=run_id,mode='PAPER',real_order=False)

    @app.get('/api/evaluation/summary')
    def summary(run_id:str|None=None,strategy_version:str=STRATEGY_VERSION):
        return service().analysis(run_id,strategy_version)['summary']

    @app.get('/api/evaluation/sessions')
    def sessions(strategy_version:str=STRATEGY_VERSION):
        return dict(sessions=[session_metrics(r) for r in service().store.query('sessions',version=strategy_version)],strategy_version=strategy_version,mode='PAPER',real_order=False)

    @app.get('/api/evaluation/sessions/{run_id}')
    def session(run_id:str,strategy_version:str=STRATEGY_VERSION):
        svc=service();rows=svc.store.query('sessions',run_id,strategy_version)
        if not rows:raise HTTPException(404,'Evaluation session not found')
        return dict(session=session_metrics(rows[0]),summary=svc.analysis(run_id,strategy_version)['summary'])

    @app.get('/api/evaluation/export/{filename}')
    def export(filename:str,run_id:str|None=None,strategy_version:str=STRATEGY_VERSION):
        parts=filename.rsplit('.',1)
        if len(parts)!=2 or parts[0] not in ('trades','opportunities','sessions') or parts[1] not in ('csv','json'):
            raise HTTPException(404,'Unknown evaluation export')
        store=service().store
        def records():return store.iter_records(parts[0],run_id,strategy_version)
        def json_chunks():
            yield '['
            for i,row in enumerate(records()):yield (',' if i else '')+json.dumps(row,ensure_ascii=False,allow_nan=False)
            yield ']'
        def csv_chunks():
            required={'benchmark_baseline_id','benchmarks','entry_order_id','confirmed_to_fill_change_pct'} if parts[0]=='opportunities' else set()
            columns=sorted(required | {k for row in records() for k in row})
            out=io.StringIO();writer=csv.DictWriter(out,fieldnames=columns);writer.writeheader()
            yield '\ufeff'+out.getvalue();out.seek(0);out.truncate(0)
            for row in records():
                flat={k:json.dumps(v,ensure_ascii=False) if isinstance(v,(dict,list)) else v for k,v in row.items()}
                for k,v in flat.items():
                    if isinstance(v,str) and v.startswith(('=','+','-','@','\t','\r')):flat[k]="'"+v
                writer.writerow(flat);yield out.getvalue();out.seek(0);out.truncate(0)
        return StreamingResponse(json_chunks() if parts[1]=='json' else csv_chunks(),
            media_type='application/json' if parts[1]=='json' else 'text/csv; charset=utf-8',
            headers={'Content-Disposition':f'attachment; filename="{filename}"'})

    @app.get('/api/evaluation/{kind}')
    def records(kind:str,run_id:str|None=None,strategy_version:str=STRATEGY_VERSION,
                limit:int=Query(100,ge=1,le=1000),offset:int=Query(0,ge=0)):
        svc=service()
        if kind in ('by-market','by-confidence','by-direction','by-rank','by-exit-reason','by-confirmation'):
            return dict(rows=svc.analysis(run_id,strategy_version)[kind],strategy_version=strategy_version,run_id=run_id,mode='PAPER',real_order=False)
        if kind not in ('trades','opportunities','blocked','orders','equity','entry_snapshots','exit_snapshots','post_exits'):
            raise HTTPException(404,'Unknown evaluation view')
        return dict(records=svc.store.query(kind,run_id,strategy_version,limit,offset),limit=limit,offset=offset,
                    strategy_version=strategy_version,run_id=run_id,mode='PAPER',real_order=False)
