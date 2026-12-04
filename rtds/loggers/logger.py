import os
from dotenv import load_dotenv
import logging
from logging.handlers import QueueHandler
from multiprocessing import Queue

log_queue=None
console_handler=None
listener=None

load_dotenv()

# Получаем значение LOG_LEVEL из переменных среды
log_level_str = os.getenv('LOG_LEVEL', 'INFO')  # используем дефолтное значение 'INFO', если переменной нет

# Преобразуем строку в константу уровня логирования
log_level = getattr(logging, log_level_str.upper())

# Настраиваем корневой логгер с указанным уровнем
logging.basicConfig(level=log_level)

print(f'Loaded logger with log_level: {log_level_str}')

# Формат строки создаётся один раз на модуль, а не на каждый вызов get_logger
formatter = logging.Formatter(
    '%(asctime)s.%(msecs)03d:%(levelname)-8s: %(name)s.%(funcName)s():%(lineno)d: %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)


def get_console_handler():
    """Единственный на процесс консольный handler — его же ведёт QueueListener."""
    global console_handler
    if console_handler is None:
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
    return console_handler


def _direct_handlers(log):
    """Handler'ы, пишущие сразу в поток (QueueHandler к ним не относится)."""
    return [h for h in log.handlers if not isinstance(h, QueueHandler)]


def get_logger(name:str, logq:Queue=None):
    """
    Логгер по имени. Идемпотентен: повторный вызов НЕ добавляет handler.

    logging.getLogger(name) отдаёт один и тот же объект на процесс, а раньше сюда на
    каждый вызов вешался новый StreamHandler/QueueHandler. Скрипты и коннекторы
    создаются заново при каждой загрузке конфигурации (store.get_config ->
    Script.__init__ -> get_logger), поэтому на k-й загрузке каждая строка печаталась
    k раз ('success build script: 10_script' x5 в логе), а список handler'ов рос
    без предела (утечка памяти + O(N) на запись).

    Правила:
      * с очередью — ровно один QueueHandler на эту очередь, прямые handler'ы
        снимаются (выводит QueueListener, иначе была бы двойная печать);
      * без очереди — один общий консольный handler на процесс;
      * propagate=False всегда: root-логгер из basicConfig дублировал записи.
    """
    global log_queue

    log = logging.getLogger(name)

    if logq:
        log_queue = logq
        for handler in _direct_handlers(log):
            log.removeHandler(handler)
        if not any(isinstance(h, QueueHandler) and h.queue is logq for h in log.handlers):
            log.addHandler(QueueHandler(logq))
    elif not _direct_handlers(log):
        log.addHandler(get_console_handler())

    log.propagate = False

    log.debug(f'get logger: {name}, {logging.getLevelName(log.getEffectiveLevel())}')

    return log


def start():
    global listener

    # Создаем QueueListener для обработки очереди
    if log_queue:
        listener = logging.handlers.QueueListener(
            log_queue,
            get_console_handler(),
            respect_handler_level=True
        )
        listener.start()

def stop():
    if listener:
        listener.stop()
