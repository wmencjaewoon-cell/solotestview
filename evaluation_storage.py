"""Bounded asynchronous evaluation persistence. No market feed or execution dependencies."""
from collections import OrderedDict, deque
from dataclasses import dataclass, fields
from copy import deepcopy
import json
import math
import os
from pathlib import Path
import queue
import threading
import time

import sqlalchemy as sa
from sqlalchemy import MetaData, Table, Column, String, Float, Text, select, func, delete, event

STRATEGY_VERSION = 'BASELINE_V1'
KINDS = ('sessions','signals','opportunities','blocked','orders','trades','entry_snapshots','exit_snapshots','equity','paper_state','summaries','benchmark_baselines','post_exits','storage_samples')
DETAILS = ('signals','opportunities','blocked','entry_snapshots','exit_snapshots','equity','benchmark_baselines','storage_samples')

@dataclass(frozen=True)
class EvaluationConfig:
    EVALUATION_DATABASE_URL: str = ''
    EVALUATION_EQUITY_SAMPLE_SECONDS: float = 10.
    EVALUATION_DETAILED_RETENTION_DAYS: int = 30
    EVALUATION_SUMMARY_RETENTION_DAYS: int = 365
    EVALUATION_CLEANUP_ENABLED: bool = False
    EVALUATION_QUEUE_SIZE: int = 10000
    EVALUATION_FALLBACK_RECORDS: int = 20000
    EVALUATION_FORWARD_MAX_DELAY_SECONDS: float = 10.
    EVALUATION_MAX_ACTIVE_OPPORTUNITIES: int = 20000
    EVALUATION_EPISODE_GAP_SECONDS: float = 300.
    EVALUATION_BENCHMARK_ALIGNMENT_SECONDS: float = 2.
    EVALUATION_BENCHMARK_MAX_QUOTE_AGE_SECONDS: float = 60.
    EVALUATION_BENCHMARK_MIN_COVERAGE: float = .8
    EVALUATION_POST_EXIT_MAX_OBSERVATION_GAP_SECONDS: float = 10.
    EVALUATION_STORAGE_SAMPLE_SECONDS: float = 60.
    EVALUATION_EXPORT_PATHS: str = ''
    EVALUATION_ARCHIVE_PATHS: str = '' 

    def __post_init__(self):
        for f in fields(self):
            v=getattr(self,f.name)
            if f.type in (int,float) and (not math.isfinite(v) or v<=0): raise ValueError(f.name)

        if self.EVALUATION_BENCHMARK_MIN_COVERAGE>1:raise ValueError('Benchmark coverage must be <= 1')

    @classmethod
    def from_env(cls):
        return cls(**{f.name:(os.environ[f.name].lower() in ('1','true') if f.type is bool else f.type(os.environ[f.name]))
                      for f in fields(cls) if f.name in os.environ})


def clean(value):
    if isinstance(value,float) and not math.isfinite(value): return None
    if isinstance(value,dict): return {str(k):clean(v) for k,v in value.items()}
    if isinstance(value,(list,tuple,set)): return [clean(v) for v in value]
    return value


class EvaluationStore:
    def __init__(self, config=None, path=None, start=True):
        self.config=config or EvaluationConfig.from_env()
        path=Path(path or Path(__file__).with_name('data')/'evaluation.db').resolve()
        self.url=self.config.EVALUATION_DATABASE_URL or 'sqlite:///'+str(path)
        self.path=path if self.url.startswith('sqlite:///') else None
        if self.path and self.config.EVALUATION_DATABASE_URL:
            self.path=Path(self.url.removeprefix('sqlite:///')).resolve()
        self.queue=queue.Queue(maxsize=self.config.EVALUATION_QUEUE_SIZE)
        self.lock=threading.RLock();self.fallback=OrderedDict();self.engine=None
        self._stop=threading.Event();self._thread=None;self._active=False;self._last_retry=0.;self._last_cleanup=0.
        self.write_count=0;self.write_errors=0;self.read_errors=0;self.dropped_records=0;self.max_queue_depth=0
        self._durations=deque(maxlen=2000);self._duration_sum=0.;self._batches=0;self.last_error=None
        self.meta=MetaData()
        self.records=Table('evaluation_records',self.meta,
            Column('kind',String(32),primary_key=True),Column('record_id',String(160),primary_key=True),
            Column('run_id',String(64),index=True),Column('strategy_version',String(64),index=True),
            Column('timestamp',Float,index=True),Column('market',String(40),index=True),Column('payload',Text,nullable=False))
        self._growth=deque(maxlen=1500);self._last_storage_sample=time.monotonic()
        self._connect()
        self._restore_storage_samples()
        if start:self.start()

    def _connect(self):
        try:
            if self.path:self.path.parent.mkdir(parents=True,exist_ok=True)
            kwargs={'connect_args':{'timeout':.2,'check_same_thread':False}} if self.url.startswith('sqlite') else {'pool_pre_ping':True,'connect_args':{'connect_timeout':2}}
            engine=sa.create_engine(self.url,**kwargs)
            if self.url.startswith('sqlite'):
                @event.listens_for(engine,'connect')
                def pragmas(conn,record):
                    conn.execute('PRAGMA journal_mode=WAL');conn.execute('PRAGMA synchronous=FULL')
            self.meta.create_all(engine);self.engine=engine;self.last_error=None
            return True
        except Exception as error:
            self.write_errors+=1;self.last_error=type(error).__name__;return False

    def start(self):
        if self._thread and self._thread.is_alive():return
        self._stop.clear();self._thread=threading.Thread(target=self._loop,name='evaluation-writer',daemon=True);self._thread.start()

    def put(self,kind,record_id,payload,version=STRATEGY_VERSION):
        if kind not in KINDS:raise ValueError('Unknown evaluation record type')
        row=clean({**deepcopy(payload),'strategy_version':version,'mode':'PAPER','real_order':False})
        item=(kind,version+':'+str(record_id),row)
        try:
            self.queue.put_nowait(item)
            self.max_queue_depth=max(self.max_queue_depth,self.queue.qsize())
            return True
        except queue.Full:
            self.dropped_records+=1;return False

    def _remember(self,items):
        with self.lock:
            for kind,key,data in items:
                identity=(kind,key)
                old=self.fallback.pop(identity,{})
                self.fallback[identity]={**old,**data}
                while len(self.fallback)>self.config.EVALUATION_FALLBACK_RECORDS:
                    self.fallback.popitem(last=False);self.dropped_records+=1

    def _write_batch(self,items):
        if self.engine is None:raise RuntimeError('Database unavailable')
        with self.engine.begin() as conn:
            for kind,key,data in items:
                where=(self.records.c.kind==kind)&(self.records.c.record_id==key)
                existing=conn.execute(select(self.records.c.payload).where(where)).scalar_one_or_none()
                merged={**(json.loads(existing) if existing else {}),**data}
                values=dict(run_id=merged.get('run_id'),strategy_version=merged['strategy_version'],timestamp=merged.get('timestamp'),
                            market=merged.get('market'),payload=json.dumps(merged,ensure_ascii=False,allow_nan=False))
                if existing is None:conn.execute(self.records.insert().values(kind=kind,record_id=key,**values))
                else:conn.execute(self.records.update().where(where).values(**values))
        self.write_count+=len(items)

    def drain_once(self):
        items=[]
        for _ in range(200):
            try:items.append(self.queue.get_nowait())
            except queue.Empty:break
        with self.lock:retry=[(kind,key,deepcopy(data)) for (kind,key),data in list(self.fallback.items())[:200]]
        if not items and not retry:return
        began=time.perf_counter();self._active=True
        try:
            if self.engine is None and time.monotonic()-self._last_retry>5:
                self._last_retry=time.monotonic();self._connect()
            self._write_batch(retry+items)
            with self.lock:
                for kind,key,data in retry:self.fallback.pop((kind,key),None)
            self.last_error=None
        except Exception as error:
            self.write_errors+=1;self.last_error=type(error).__name__;self._remember(items)
        finally:
            elapsed=(time.perf_counter()-began)*1000
            self._durations.append(elapsed);self._duration_sum+=elapsed;self._batches+=1
            for _ in items:self.queue.task_done()
            self._active=False

    def _loop(self):
        while not self._stop.is_set() or not self.queue.empty():
            self.drain_once()
            if time.monotonic()-self._last_storage_sample>=self.config.EVALUATION_STORAGE_SAMPLE_SECONDS:
                try:self.sample_storage()
                except Exception as error:self.write_errors+=1;self.last_error=type(error).__name__
                self._last_storage_sample=time.monotonic()
            if self.config.EVALUATION_CLEANUP_ENABLED and time.monotonic()-self._last_cleanup>=3600:
                try:self.cleanup()
                except Exception as error:self.write_errors+=1;self.last_error=type(error).__name__
                self._last_cleanup=time.monotonic()
            self._stop.wait(.1 if not self.fallback else 1.)

    def flush(self,timeout=15):
        end=time.monotonic()+timeout
        while time.monotonic()<end:
            if not self._thread:self.drain_once()
            if self.queue.unfinished_tasks==0 and not self._active:return not bool(self.fallback)
            time.sleep(.01)
        return False

    def close(self):
        self.flush();self._stop.set()
        if self._thread:self._thread.join(15)
        if self.engine:self.engine.dispose()

    def iter_records(self,kind,run_id=None,version=STRATEGY_VERSION,limit=None,offset=0):
        with self.lock:
            fallback={key:deepcopy(data) for (k,key),data in self.fallback.items() if k==kind
                and (not run_id or data.get('run_id')==run_id) and (not version or data.get('strategy_version')==version)}
        seen=set();count=0
        if self.engine:
            try:
                stmt=select(self.records.c.record_id,self.records.c.payload).where(self.records.c.kind==kind)
                if run_id:stmt=stmt.where(self.records.c.run_id==run_id)
                if version:stmt=stmt.where(self.records.c.strategy_version==version)
                stmt=stmt.order_by(self.records.c.timestamp,self.records.c.record_id)
                if not fallback:
                    stmt=stmt.offset(offset)
                    if limit is not None:stmt=stmt.limit(limit)
                with self.engine.connect() as conn:
                    cursor=conn.execute(stmt.execution_options(stream_results=True))
                    while True:
                        batch=cursor.fetchmany(500)
                        if not batch:break
                        for key,payload in batch:
                            row=json.loads(payload)
                            if key in fallback:row.update(fallback[key]);seen.add(key)
                            if fallback and count<offset:count+=1;continue
                            if fallback and limit is not None and count>=offset+limit:return
                            count+=1;yield row
            except Exception:self.read_errors+=1
        for key,row in fallback.items():
            if key not in seen:
                if count>=offset and (limit is None or count<offset+limit):yield row
                count+=1

    def query(self,kind,run_id=None,version=STRATEGY_VERSION,limit=None,offset=0):
        return list(self.iter_records(kind,run_id,version,limit,offset))

    def cleanup(self,now=None):
        if not self.config.EVALUATION_CLEANUP_ENABLED or not self.engine:return 0
        now=time.time() if now is None else now;cutoff=now-self.config.EVALUATION_DETAILED_RETENTION_DAYS*86400
        from evaluation_service import Aggregate, bucket
        rollups={}
        fields={'confidence':'confidence','direction':'directional_score','rank':'scanner_rank','confirmation':'confirmation_latency_ms','market':'market'}
        with self.engine.begin() as conn:
            cursor=conn.execute(select(self.records.c.payload).where(self.records.c.kind=='opportunities',self.records.c.timestamp<cutoff))
            while True:
                batch=cursor.fetchmany(500)
                if not batch:break
                for payload, in batch:
                    row=json.loads(payload);day=int(row['timestamp']//86400)
                    partitions=[('total','all','all')]+[(g,str(row.get(f) or 'UNKNOWN') if g=='market' else bucket(row.get(f),g),row.get('signal','BUY')) for g,f in fields.items()]
                    for group,label,side in partitions:
                        key=(row['strategy_version'],row['run_id'],day,group,label,side)
                        rollups.setdefault(key,Aggregate()).add(row,False)
            for (version,run,day,group,label,side),acc in rollups.items():
                key=f'{version}:rollup:{run}:{day}:{group}:{label}:{side}'
                where=(self.records.c.kind=='summaries')&(self.records.c.record_id==key)
                old=conn.execute(select(self.records.c.payload).where(where)).scalar_one_or_none()
                if old:acc.merge(json.loads(old)['accumulator'])
                payload=dict(run_id=run,strategy_version=version,timestamp=day*86400,summary_kind='opportunity_rollup',
                    group=group,bucket=label,signal=side,accumulator=acc.dump(),mode='PAPER',real_order=False)
                values=dict(run_id=run,strategy_version=version,timestamp=day*86400,payload=json.dumps(payload))
                if old:conn.execute(self.records.update().where(where).values(**values))
                else:conn.execute(self.records.insert().values(kind='summaries',record_id=key,**values))
            result=conn.execute(delete(self.records).where(self.records.c.kind.in_(DETAILS),self.records.c.timestamp<cutoff))
        return result.rowcount

    def storage(self):
        counts={};oldest=newest=None
        if self.engine:
            try:
                with self.engine.connect() as conn:
                    counts=dict(conn.execute(select(self.records.c.kind,func.count()).group_by(self.records.c.kind)).all())
                    oldest,newest=conn.execute(select(func.min(self.records.c.timestamp),func.max(self.records.c.timestamp))).one()
            except Exception:self.read_errors+=1
        durations=sorted(self._durations)
        files=self.database_files();size=sum(v['size_bytes'] for v in files.values()) if self.path else None
        growth=self.storage_growth()
        return dict(database_type='SQLite' if self.path else 'PostgreSQL',database_path=str(self.path) if self.path else None,
            persistence='IN_MEMORY_FALLBACK' if self.fallback or self.engine is None else 'DATABASE',database_size_bytes=size,
            record_counts=counts,oldest_record_at=oldest,newest_record_at=newest,write_count=self.write_count,write_errors=self.write_errors,read_errors=self.read_errors,
            persistence_avg_ms=self._duration_sum/self._batches if self._batches else None,
            persistence_p95_ms=durations[min(len(durations)-1,math.ceil(len(durations)*.95)-1)] if durations else None,
            timing_basis='database_batch',queue_depth=self.queue.qsize(),max_queue_depth=self.max_queue_depth,dropped_records=self.dropped_records,
            fallback_records=len(self.fallback),last_error=self.last_error,cleanup_enabled=self.config.EVALUATION_CLEANUP_ENABLED,
            detailed_retention_days=self.config.EVALUATION_DETAILED_RETENTION_DAYS,summary_retention_days=self.config.EVALUATION_SUMMARY_RETENTION_DAYS,
            protected_records=['sessions','orders','trades','summaries','post_exits'],equity_sample_seconds=self.config.EVALUATION_EQUITY_SAMPLE_SECONDS,
            database_files=files,database_main_size_bytes=files['main']['size_bytes'],
            database_wal_size_bytes=files['wal']['size_bytes'],database_shm_size_bytes=files['shm']['size_bytes'],
            total_database_storage_bytes=size,auxiliary_storage=self.auxiliary_storage(),growth=growth,storage_measured_at=time.time(),
            records_per_hour=growth['records_per_hour'],database_growth_bytes_per_hour=growth['database_growth_bytes_per_hour'])

    def database_files(self):
        result={}
        for key,suffix in (('main',''),('wal','-wal'),('shm','-shm')):
            path=Path(str(self.path)+suffix) if self.path else None
            try:
                size=path.stat().st_size if path else None
                exists=bool(path)
            except FileNotFoundError:
                size=0;exists=False
            result[key]=dict(path=str(path) if path else None,exists=exists,size_bytes=size)
        return result

    def auxiliary_storage(self):
        def sizes(setting,defaults):
            roots=[Path(x).expanduser() for x in setting.split(os.pathsep) if x] if setting else defaults
            seen=set();total=0;files=0
            excluded={str(self.path)+suffix for suffix in ('','-wal','-shm')} if self.path else set()
            for root in roots:
                paths=root.rglob('*') if root.is_dir() else [root]
                for path in paths:
                    try:
                        resolved=str(path.resolve())
                        if path.is_symlink() or not path.is_file() or resolved in seen or resolved in excluded:continue
                        seen.add(resolved);total+=path.stat().st_size;files+=1
                    except FileNotFoundError:continue
            return dict(size_bytes=total,file_count=files,paths=[str(p) for p in roots])
        base=self.path.parent if self.path else Path(__file__).with_name('data')
        return dict(exports=sizes(self.config.EVALUATION_EXPORT_PATHS,[base/'exports']),
                    archives=sizes(self.config.EVALUATION_ARCHIVE_PATHS,[base/'paper_sessions.json',base/'archives']),
                    scope='configured_server_paths_excludes_browser_downloads')

    def _restore_storage_samples(self):
        if not self.engine:return
        try:
            with self.engine.connect() as conn:
                rows=conn.execute(select(self.records.c.payload).where(self.records.c.kind=='storage_samples').order_by(self.records.c.timestamp.desc()).limit(1500)).scalars().all()
            self._growth.extend(reversed([json.loads(row) for row in rows]))
        except Exception:self.read_errors+=1

    def sample_storage(self,now=None):
        if not self.engine:return
        now=time.time() if now is None else now
        with self.engine.connect() as conn:
            count=conn.execute(select(func.count()).select_from(self.records).where(self.records.c.kind!='storage_samples')).scalar_one()
        files=self.database_files();total=sum(f['size_bytes'] for f in files.values()) if self.path else None
        row=dict(timestamp=now,record_count=count,total_database_storage_bytes=total,database_files=files,
                 strategy_version=STRATEGY_VERSION,mode='PAPER',real_order=False)
        self._write_batch([('storage_samples',STRATEGY_VERSION+':'+repr(now),row)])
        with self.lock:self._growth.append(row)

    def storage_growth(self):
        with self.lock:points=list(self._growth)
        def rate(first,last,required_seconds=60):
            elapsed=last['timestamp']-first['timestamp'] if first and last else 0
            ready=elapsed>=required_seconds
            records=last['record_count']-first['record_count'] if ready else None
            size=last['total_database_storage_bytes']-first['total_database_storage_bytes'] if ready and first['total_database_storage_bytes'] is not None and last['total_database_storage_bytes'] is not None else None
            return dict(ready=ready,start_at=first['timestamp'] if first else None,end_at=last['timestamp'] if last else None,
                        observed_seconds=elapsed,record_delta=records,database_growth_bytes=size,
                        records_per_hour=records*3600/elapsed if ready else None,
                        database_growth_bytes_per_hour=size*3600/elapsed if size is not None else None)
        first,last=(points[0],points[-1]) if points else (None,None)
        windows={}
        for h in (1,6,24):
            anchor=next((p for p in reversed(points) if last and p['timestamp']<=last['timestamp']-h*3600),None)
            windows[f'{h}h']=rate(anchor,last,h*3600)
        return dict(rate(first,last),windows=windows,sample_count=len(points),sample_seconds=self.config.EVALUATION_STORAGE_SAMPLE_SECONDS,
                    basis='observed_endpoint_net_growth_no_daily_forecast',record_count_excludes=['storage_samples'])
