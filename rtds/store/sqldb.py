import time
from typing import Optional
from sqlalchemy import create_engine, String, Integer, Boolean, Float, DateTime, Text, func, select, delete, and_
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from datetime import datetime, timedelta, timezone
import sys, os
from dotenv import load_dotenv


sys.path.extend(['.', '..'])

from models.tag import Tag as DTag, TagType, TagValue, get_tag_type, get_tag_value
from models.producer_last_id import ProducerLastId
from connectors.connector_info import ConnectorInfo
from scripts.script import Script as DScript
from loggers import logger
from metrics import server as metrics

load_dotenv()

log = logger.get_logger('store')

BATCH_SIZE = int(os.getenv('STORE_BATCH_SIZE', '100'))
STORE_HISTORY_HOURS = int(os.getenv('STORE_HISTORY_HOURS', '24'))
SQL_ENGINE_ECHO = os.getenv('STORE_SQL_ENGINE_ECHO', 'false').lower() in ('true', '1', 'on','yes')
DB_URL = os.getenv('STORE_DB_URL','sqlite:///data/history.db')
# sqlite по умолчанию ждёт write-блокировку 5 с — мало, когда storage пишет батчи;
# при загрузке конфига (set_config) DDL/DML ждал бы и падал с "database is locked"
STORE_DB_TIMEOUT = int(os.getenv('STORE_DB_TIMEOUT', '30'))

# sqlite3 создаёт файл, но не каталог: без этого connect даёт
# "unable to open database file" (тот же паттерн, что в core/db.py)
if DB_URL.startswith('sqlite:///'):
    _db_dir = os.path.dirname(DB_URL[len('sqlite:///'):])
    if _db_dir:
        os.makedirs(_db_dir, exist_ok=True)

# Стратегия архивации (см. readme: deadband + anti-drift max_age).
# По умолчанию выключено (0) -> каждое изменение пишется в history (прежнее поведение).
DEADBAND = float(os.getenv('STORE_DEADBAND', '0'))
MAX_AGE = int(os.getenv('STORE_MAX_AGE', '0'))
ARCHIVE_FILTERING = (DEADBAND > 0 or MAX_AGE > 0)
# tag_id -> (value, status, time) последней записанной в history записи
_last_archived = {}

metrics_queue = None
engine = None

class Base(DeclarativeBase):
    pass

class Connector(Base):
    __tablename__ = 'connectors'
    id: Mapped[str] = mapped_column(String(100), primary_key=True)
    cycle: Mapped[int] = mapped_column(Integer, default=1)
    is_read_only: Mapped[bool]  = mapped_column(Boolean, default=False)
    connection_string: Mapped[str] = mapped_column(String(200))
    description: Mapped[Optional[str]] = mapped_column(String(200))
    updated_at: Mapped[datetime] = mapped_column(DateTime)

class Script(Base):
    __tablename__ = 'scripts'
    id: Mapped[str] = mapped_column(String(10), primary_key=True)
    cycle: Mapped[int] = mapped_column(Integer, default=1)
    is_active: Mapped[bool] = mapped_column(Boolean, default=False)
    script: Mapped[str] = mapped_column(Text)
    description: Mapped[Optional[str]] = mapped_column(String(200))
    updated_at: Mapped[datetime] = mapped_column(DateTime)

class Tag(Base):
    __tablename__ = 'tags'
    id: Mapped[str] = mapped_column(String(200), primary_key=True)
    type_: Mapped[str] = mapped_column(String(10))
    min_: Mapped[float] = mapped_column(Float, default=0)
    max_: Mapped[float] = mapped_column(Float, default=0)
    is_log: Mapped[bool] = mapped_column(Boolean, default=False)
    connector_name: Mapped[Optional[str]] = mapped_column(String(100))
    source: Mapped[Optional[str]] = mapped_column(String(100))
    value: Mapped[Optional[str]] = mapped_column(String(100))
    description: Mapped[Optional[str]] = mapped_column(String(200))
    updated_at: Mapped[datetime] = mapped_column(DateTime)

class History(Base):
    __tablename__ = 'history'
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tag_time: Mapped[datetime] = mapped_column(DateTime, index=True)
    tag_id: Mapped[str] = mapped_column(String(10), index=True)
    status: Mapped[int] = mapped_column(Integer)    
    bool_value: Mapped[Optional[bool]] = mapped_column(Boolean)    
    int_value: Mapped[Optional[int]] = mapped_column(Integer)    
    float_value: Mapped[Optional[float]] = mapped_column(Float)    
    var_value: Mapped[Optional[str]] = mapped_column(String(500))    

class Current(Base):
    __tablename__ = 'current'
    tag_id: Mapped[str] = mapped_column(String(10), primary_key=True)
    tag_time: Mapped[datetime] = mapped_column(DateTime)
    status: Mapped[int] = mapped_column(Integer)    
    bool_value: Mapped[Optional[bool]] = mapped_column(Boolean)    
    int_value: Mapped[Optional[int]] = mapped_column(Integer)    
    float_value: Mapped[Optional[float]] = mapped_column(Float)    
    var_value: Mapped[Optional[str]] = mapped_column(String(500))    

class State(Base):
    __tablename__ = 'state'
    id: Mapped[str] = mapped_column(String(50), primary_key=True)
    value: Mapped[Optional[str]] = mapped_column(String(100))    
    description: Mapped[Optional[str]] = mapped_column(String(500))    


def get_engine():
    global engine
    if not engine:
        kwargs = {}
        if DB_URL.startswith('sqlite'):
            # timeout: ждать write-блокировку до STORE_DB_TIMEOUT секунд вместо
            # мгновенного OperationalError "database is locked" при конкурентных
            # батчах storage (см. также WAL в init_db)
            kwargs['connect_args'] = {'timeout': STORE_DB_TIMEOUT}
        engine = create_engine(DB_URL, echo=SQL_ENGINE_ECHO, **kwargs)
    return engine

def _add_connectors(session: Session, connectors: dict):
    for item in connectors.values():
        log.debug(f'save connector item: {item}')
        connector = Connector(
            id=item.name,
            cycle=item.cycle,
            is_read_only=item.is_read_only,
            connection_string=item.connection_string,
            description=item.description,
            updated_at=datetime.now(timezone.utc)
        )
        session.add(connector)
        log.debug(f'save connector item: {connector}')

def set_connectors(connectors:dict):
    engine = get_engine()
    with Session(engine) as session:
        _add_connectors(session, connectors)
        session.commit()

def _add_tags(session: Session, tags: dict):
    for item in tags.values():
        log.debug(f'save tag item: {item}')
        connector = Tag(
            id=item.name,
            type_=item.get_type_name(),
            min_=item.min_,
            max_=item.max_,
            is_log=item.is_log,
            connector_name=item.connector_name,            
            source=item.source,
            value=item.value,
            description=item.description,
            updated_at=datetime.now(timezone.utc)
        )
        session.add(connector)

def set_tags(tags:dict):
    engine = get_engine()
    with Session(engine) as session:
        _add_tags(session, tags)
        session.commit()

def _add_scripts(session: Session, scripts: dict):
    for item in scripts.values():
        log.debug(f'save script item: {item}')
        script = Script(
            id=item.name,
            cycle=item.cycle,
            is_active=item.is_active,
            script=item.script,
            description=item.description,
            updated_at=datetime.now(timezone.utc)
        )
        session.add(script)

def set_scripts(scripts:dict):
    engine = get_engine()
    with Session(engine) as session:
        _add_scripts(session, scripts)
        session.commit()

def get_config(server):
    """
    Загрузить конфигурацию из БД
    """
    log.info('loading config from db')
    tags = {}
    connector_infos = {}
    scripts = {}

    engine = get_engine()
    with Session(engine) as session:
        for item in session.scalars(select(Tag)).all():
            tag = DTag(name=item.id, 
                    type_=get_tag_type(item.type_), 
                    connector_name=item.connector_name,
                    is_log=item.is_log,
                    max_=item.max_,
                    min_=item.min_, 
                    source=item.source,
                    value=item.value,
                    description=item.description
                    )
            tags[tag.name] = tag

        for item in session.scalars(select(Connector)).all():
            connector_info = ConnectorInfo(
                name=item.id,
                cycle=item.cycle,
                connection_string=item.connection_string,
                tags = [(key, tag) for key, tag in tags.items() if tag.connector_name==item.id],
                is_read_only=item.is_read_only,
                description=item.description
            )
            connector_infos[item.id] = connector_info

        for item in session.scalars(select(Script)).all():
            script = DScript(
                server=server,
                name=item.id,
                cycle=item.cycle,
                script=item.script,
                is_active=item.is_active,
                description=item.description)
            scripts[script.name] = script

    # сохраним состояние конфигурации
    set_state(connector_infos, tags, scripts)

    return connector_infos, tags, scripts

def set_config(connectors, tags, scripts, meta: dict = None):
    """
    Сохранить конфигурацию в БД (атомарная замена)

    Раньше здесь был drop_all+create_all: в окне между DROP и CREATE конкурентные
    читатели (GET /api/state в API-процессе, reload в главном) падали с
    "no such table", а если DROP прерывался на database is locked (батч storage) —
    база оставалась вовсе без таблиц и сервер падал по кругу. Плюс drop_all
    стирал history/current вместе с конфигурацией.

    Теперь: идемпотентный create_all (без окна) и ОДНА write-транзакция,
    заменяющая только конфигурационные таблицы (tags/connectors/scripts) и
    meta-строки state. В WAL читатели видят старую конфигурацию до commit;
    history/current не затрагиваются — архив переживает загрузку конфига.

    meta (лист Meta из config.ods) пишется в таблицу state строками
    config_version / config_hash / config_source — их отдаёт /api/state,
    reload (set_state) эти строки не трогает.
    """
    engine = get_engine()

    # идемпотентно (checkfirst=True): гарантирует таблицы без destructive DDL
    Base.metadata.create_all(engine)

    with Session(engine) as session:
        session.execute(delete(Connector))
        session.execute(delete(Tag))
        session.execute(delete(Script))

        if connectors:
            _add_connectors(session, connectors)

        if tags:
            _add_tags(session, tags)

        if scripts:
            _add_scripts(session, scripts)

        if meta:
            for state_id, desc in (
                    ('config_version', 'registry revision loaded from config.ods'),
                    ('config_hash', 'sha256 snapshot of the loaded config'),
                    ('config_source', 'who published this config')):
                key = {'config_version': 'registry_rev',
                       'config_hash': 'config_hash',
                       'config_source': 'source'}[state_id]
                if meta.get(key) is None:
                    continue
                session.merge(State(id=state_id, value=str(meta[key]),
                                    description=desc))

        session.commit()

    if meta and meta.get('registry_rev') is not None:
        log.info(f"config version stored: {meta.get('registry_rev')} "
                 f"({meta.get('source')})")


def get_meta() -> dict:
    """Версия загруженной конфигурации из state (для выгрузки config.ods)."""
    engine = get_engine()
    meta = {}
    with Session(engine) as session:
        rows = {s.id: s.value for s in session.scalars(select(State)).all()}
    if rows.get('config_version') is not None:
        meta['registry_rev'] = rows['config_version']
    if rows.get('config_hash') is not None:
        meta['config_hash'] = rows['config_hash']
    if rows.get('config_source') is not None:
        meta['source'] = rows['config_source']
    return meta

def export_config():
    """
    Экспортировать конфигурацию в файл
    """
    log.info('loading config from db')
    tags = {}
    connectors = {}
    scripts = {}

    engine = get_engine()
    with Session(engine) as session:
        for item in session.scalars(select(Tag)).all():
            tag = { 
                    "name": item.id, 
                    "type_": item.type_, 
                    "connector_name": item.connector_name,
                    "is_log": item.is_log,
                    "max_": item.max_,
                    "min_": item.min_, 
                    "source": item.source,
                    "value": item.value,
                    "description": item.description
                  }
            tags[tag["name"]] = tag

        for item in session.scalars(select(Connector)).all():
            log.debug(f'get connector item: {item}')
            connector = {
                "name": item.id,
                "cycle": item.cycle,
                "connection_string": item.connection_string,
                "is_read_only": item.is_read_only,
                "description": item.description
            }
            connectors[connector["name"]] = connector

        for item in session.scalars(select(Script)).all():
            log.debug(f'get script item: {item}')
            script = {
                "name": item.id,
                "cycle": item.cycle,
                "script": item.script,
                "is_active": item.is_active,
                "description": item.description
            }
            scripts[script["name"]] = script

    return connectors, tags, scripts
    
def get_history(start_time, size):
    """
    Получить историю тегов отсортированной по времени
    """
    # проверим тип start_time
    if not isinstance(start_time, datetime):
        if start_time:
            start_time = datetime.fromisoformat(start_time)
        else:
            start_time = datetime.now(timezone.utc) - timedelta(days=1)

    engine = get_engine()
    with Session(engine) as session:
        if start_time:
            query = (
                select(History, Tag)
                .join(Tag, History.tag_id == Tag.id)
                .filter(History.tag_time > start_time)
                .order_by(History.tag_time.asc()).limit(size)
            )
            for row in session.execute(query).all():
                yield {
                    "id": row.History.tag_id,
                    "tm": f"{row.History.tag_time.isoformat()}Z", # это время в UTC
                    "tp": row.Tag.type_,  # Тип тега из Tag
                    "st": row.History.status,
                    "vl": get_tag_value(
                        type_ = row.Tag.type_, 
                        bool_value = row.History.bool_value,
                        int_value = row.History.int_value,
                        float_value = row.History.float_value,
                        var_value = row.History.var_value
                    )
                }

# получить текущие значения тегов            
def get_current():
    """
    Получить текущие значения тегов
    """
    engine = get_engine()
    with Session(engine) as session:
        query = (
            select(Current, Tag)
            .join(Tag, Current.tag_id == Tag.id)
        )
        for row in session.execute(query).all():
            yield {
                "id": row.Current.tag_id,
                "tm": f"{row.Current.tag_time.isoformat()}Z", # это время в UTC
                "tp": row.Tag.type_,  # Тип тега из Tag
                "st": row.Current.status,
                "vl": get_tag_value(
                    type_ = row.Tag.type_, 
                    bool_value = row.Current.bool_value,
                    int_value = row.Current.int_value,
                    float_value = row.Current.float_value,
                    var_value = row.Current.var_value
                )
            }

def set_state(connectors, tags, scripts):
    engine = get_engine()    
    with Session(engine) as session:
        
        # удалить старые записи (connectors, tags, scripts, config_time)
        stmt = delete(State).where(State.id.in_(['connectors', 'tags', 'scripts', 'config_time']))
        session.execute(stmt)

        if connectors:
            count = len(connectors)
            state = State(
                id='connectors',
                value=f'{count}',
                description='connectors count'
            )
            session.add(state)
    
        if tags:
            count = len(tags)
            state = State(
                id='tags',
                value=f'{count}',
                description='tags count'
            )
            session.add(state)

        if scripts:
            count = len(scripts)
            state = State(
                id='scripts',
                value=f'{count}',
                description='scripts count'
            )
            session.add(state)
        
        state = State(
            id='config_time',
            value=f'{datetime.now(timezone.utc)}',
            description='configuration loading time'
        )
        session.add(state)

        session.commit()

def get_state():
    """
    Получить текущие состояние системы
    """
    engine = get_engine()
    with Session(engine) as session:
        query = select(State)
        for state in session.scalars(query).all():
            yield {
                "id": state.id,
                #"tm": f"{state.updated_at.isoformat()}Z", # это время в UTC
                "ds": state.description,  # Тип тега из Tag
                "vl": state.value,
            }

def init_db(log_queue=None):
    global log, engine

    log = logger.get_logger('store', log_queue)

    engine = get_engine()
    # 🔑 Включаем WAL (жизненно важно!)
    from sqlalchemy import text
    with engine.connect() as conn:
        conn.execute(text("PRAGMA journal_mode=WAL"))
        conn.execute(text("PRAGMA synchronous=NORMAL"))  # баланс скорости и надёжности
        conn.commit()
    Base.metadata.create_all(engine)
    log.info('database initialized')

def delete_old_history():
    if STORE_HISTORY_HOURS:
        engine = get_engine()
        with Session(engine) as session:
        
            start_time = time.time()
            try:
                state_query = (
                    select(State)
                    .filter(State.id == 'producer_last_id')
                )
                state = session.scalars(state_query).one_or_none()

                # удалить старые строки из history
                delete_time = datetime.now(timezone.utc) - timedelta(hours=STORE_HISTORY_HOURS)
                if state and state.value:
                    last_id = int(state.value)
                    query = (
                        delete(History)
                        .where(
                            and_(History.tag_time < delete_time, History.id < last_id)
                        )
                    )
                else:
                    query = (
                        delete(History)
                        .where(History.tag_time < delete_time)
                    )
            
                result = session.execute(query)  
                deleted_count = result.rowcount
                session.commit()
                
                if deleted_count > 0:
                    log.debug(f'deleted old history: {deleted_count} rows, pid {os.getpid()}')
                else:
                    log.debug(f'no old history, pid {os.getpid()}')

                if metrics_queue:
                    metrics_queue.put(
                        metrics.Metric(
                            name    = metrics.MetricEnum.STORE_DURATION,
                            labels  = ['delete_old_history','ok'],
                            value   = time.time() - start_time
                        )
                    )
            except Exception as e:
                session.rollback()
                log.error(f'Error deleting old history: {e}')
                if metrics_queue:
                    metrics_queue.put(
                        metrics.Metric(
                            name    = metrics.MetricEnum.STORE_DURATION,
                            labels  = ['delete_old_history','error'],
                            value   = time.time() - start_time
                        )
                    )

def clear_config():
    """
    Полный сброс: конфигурация + архив (history/current) + служебные строки state.

    Раньше здесь тоже был drop_all+create_all (см. set_config): в окне между DROP и
    CREATE читатели (GET /api/state) падали с "no such table: state", а прерванный
    на database is locked DROP оставлял базу вовсе без схемы — сервер поднимался по
    кругу. Теперь схема не затрагивается: идемпотентный create_all (гарантирует
    таблицы на базе, созданной старым кодом) и ОДНА write-транзакция с DELETE.
    В WAL читатели видят старые данные до commit, история операций остаётся.
    """
    engine = get_engine()
    Base.metadata.create_all(engine)

    with Session(engine) as session:
        session.execute(delete(History))
        session.execute(delete(Current))
        session.execute(delete(Tag))
        session.execute(delete(Connector))
        session.execute(delete(Script))
        session.execute(delete(State))
        session.commit()

    # кэш архивации живёт в процессе storage — здесь чистится копия этого процесса
    _last_archived.clear()
    log.info('configuration cleared')

def collect_store_metrics():
    metrics.collect_process_metrics('store', metrics_queue)

    if metrics_queue:
        engine = get_engine()
        with Session(engine) as session:
            query = (
                select(func.count())
                .select_from(History)
            )
            rows_count = session.execute(query).scalar()
            metrics_queue.put(
                metrics.Metric(
                    name    = metrics.MetricEnum.STORE_ROWS_GAUGE,
                    value   = rows_count
                )
            )
            
        path = DB_URL[10:]
        try: 
            size_in_bytes = os.path.getsize(path)
            size_in_mb = size_in_bytes / 1024 / 1024

            metrics_queue.put(
                metrics.Metric(
                    name    = metrics.MetricEnum.STORE_SIZE_GAUGE,
                    value   = size_in_mb
                )
            )
        except Exception as e:
            log.warning(f'Fail get store size {e}')
        
def _changed(prev_value, prev_status, item):
    # изменение качества сигнала всегда архивируем
    if prev_status != item.status:
        return True
    if item.type_ == TagType.FLOAT and DEADBAND > 0:
        try:
            return abs(float(item.value) - float(prev_value)) > DEADBAND
        except (TypeError, ValueError):
            return True
    return prev_value != item.value

def _should_archive(item):
    now = item.update_time
    prev = _last_archived.get(item.name)
    if prev is not None:
        prev_value, prev_status, prev_time = prev
        changed = _changed(prev_value, prev_status, item)
        aged = MAX_AGE > 0 and (now - prev_time).total_seconds() >= MAX_AGE
        if not changed and not aged:
            return False
    _last_archived[item.name] = (item.value, item.status, now)
    return True

def run(log_queue, store_queue, metricsq):
    global metrics_queue

    batch = []
    currents = []

    log = logger.get_logger('store', log_queue)   
    log.info('store process started')
    
    if metricsq:
        metrics_queue = metricsq
    
    last_collect_metrics = time.time()

    while True:
            
            try:
                # получить значение из очереди если есть
                if store_queue.empty():
                    # получим метрики базы
                    if time.time() - last_collect_metrics > 60:
                        collect_store_metrics()
                        last_collect_metrics = time.time()
                    else:
                        time.sleep(0.1)
                    continue

                item = store_queue.get()
            
                if not isinstance(item, TagValue) and not isinstance(item, ProducerLastId):
                    log.warning(f'Unsupport type: {item}')
                    continue
                
                if isinstance(item, TagValue):
                    if item.is_log and (not ARCHIVE_FILTERING or _should_archive(item)):
                        history = History(
                            tag_id=item.name,
                            tag_time=item.update_time,
                            status=item.status,
                            bool_value = item.value if item.type_==TagType.BOOL else None,
                            int_value = item.value if item.type_==TagType.INT else None,
                            float_value = item.value if item.type_==TagType.FLOAT else None,
                            var_value = ','.join([str(a) for a in item.value]) if item.type_ in [TagType.DATETIME, TagType.STR, TagType.ARRAY] else None                
                        )                    
                        batch.append(history)                    
                    
                    current = {
                        "tag_id": item.name,
                        "tag_time": item.update_time,
                        "status": item.status,
                        "bool_value": item.value if item.type_==TagType.BOOL else None,
                        "int_value": item.value if item.type_==TagType.INT else None,
                        "float_value": item.value if item.type_==TagType.FLOAT else None,
                        "var_value": ','.join([str(a) for a in item.value]) if item.type_ in [TagType.DATETIME, TagType.STR, TagType.ARRAY] else None
                    }                
                    currents.append(current)

                    if len(batch) >= BATCH_SIZE or store_queue.empty():
                        batch_write(batch)                        
                        batch = []

                    if len(currents) >= BATCH_SIZE or store_queue.empty():
                        currents_write(currents)                        
                        currents = []

                    # удалить старые записи из history
                    if len(batch) >= BATCH_SIZE or len(currents) >= BATCH_SIZE or store_queue.empty():
                        delete_old_history()
                
                if isinstance(item, ProducerLastId):
                    write_producer_last_id(item.lastId)

            except KeyboardInterrupt:
                log.warn('store process stopped')
                break
            except Exception as e:
                log.error(f'fail store value: {item}, error: {e}')
        

def batch_write(batch):
    engine = get_engine()    
    with Session(engine) as session:
        start_time = time.time()
        try:
            session.bulk_save_objects(batch)
            session.commit()
            log.debug(f'success stored batch: {len(batch)}')
            if metrics_queue:
                metrics_queue.put(
                    metrics.Metric(
                        name    = metrics.MetricEnum.STORE_DURATION,
                        labels  = ['batch_write','ok'],
                        value   = time.time() - start_time
                    )
                )
        except Exception as e:
            log.error(f'fail store batch: {len(batch)}, error: {e}')
            if metrics_queue:
                metrics_queue.put(
                    metrics.Metric(
                        name    = metrics.MetricEnum.STORE_DURATION,
                        labels  = ['batch_write','error'],
                        value   = time.time() - start_time
                    )
                )

def currents_write(items):
    engine = get_engine()
    with Session(engine) as session:
        start_time = time.time()
        try:
            #Атомарный UPSERT для всех записей
            stmt = sqlite_insert(Current).values(items)
            on_conflict_stmt = stmt.on_conflict_do_update(
                    index_elements=[Current.tag_id],
                    set_={
                        "tag_time": stmt.excluded.tag_time,
                        "status": stmt.excluded.status,
                        "bool_value": stmt.excluded.bool_value,
                        "int_value": stmt.excluded.int_value,
                        "float_value": stmt.excluded.float_value,
                        "var_value": stmt.excluded.var_value
                    }
                )
            
            session.execute(on_conflict_stmt)
            session.commit()

            log.debug(f'success stored current: {len(items)}')
            
            if metrics_queue:
                metrics_queue.put(
                    metrics.Metric(
                        name    = metrics.MetricEnum.STORE_DURATION,
                        labels  = ['currents_write','ok'],
                        value   = time.time() - start_time
                    )
                )

        except Exception as e:
            log.error(f'fail store current: {len(items)}, error: {e}')
            if metrics_queue:
                metrics_queue.put(
                    metrics.Metric(
                        name    = metrics.MetricEnum.STORE_DURATION,
                        labels  = ['currents_write','error'],
                        value   = time.time() - start_time
                    )
                )

def write_producer_last_id(lastId):
    engine = get_engine()
    with Session(engine) as session:
        # Обновляем State
        # Атомарный UPSERT для всех записей
        stmt = sqlite_insert(State).values({'id':'producer_last_id', 'value': f'{lastId}'})
        on_conflict_stmt = stmt.on_conflict_do_update(
            index_elements=[State.id], set_={"value": stmt.excluded.value, "description": "Last sended id to kafka"}
        )            
        session.execute(on_conflict_stmt)
        session.commit()
        log.debug(f"Updated state producer_last_id={lastId}")

if __name__ == '__main__':    
    engine = create_engine(DB_URL, echo=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)