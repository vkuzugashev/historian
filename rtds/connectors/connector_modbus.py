from multiprocessing import Queue
import queue
from pyModbusTCP.client import ModbusClient
from loggers import logger
from models.tag import TagType, Tag, TagValue
from connectors.connector_abc import ConnectorABC

class ConnectorModbus(ConnectorABC):
    '''
    ConnectorModbus v0.1
    connection_string: host=xx.xx.xx.xx; port=502; unit_id=1, timeout=xx; auto_open=true; auto_close=true
    '''
    host:str=None
    port:int=502
    unit_id:int=1
    timeout:float=30
    auto_open:bool=True
    auto_close:bool=True
    client:ModbusClient=None   

    def __init__(self, 
                 log, 
                 name:str, 
                 cycle:int, 
                 connection_string:str, 
                 tags, 
                 read_queue:Queue=None, 
                 is_read_only:bool=True, 
                 write_queue:Queue=None, 
                 description:str=None, 
                 metrics_queue:Queue=None):
        
        super().__init__(log, 
                         name, 
                         cycle, 
                         connection_string, 
                         tags, 
                         read_queue, 
                         is_read_only,
                         write_queue, 
                         description, 
                         metrics_queue)
        
        try:
            self.host=self.connection_string['host']
            self.port=int(self.connection_string['port'])
            self.timeout=float(self.connection_string['timeout'])
            self.unit_id=int(self.connection_string['unit_id'])
            self.auto_open=self.connection_string['auto_open'].lower() in ['true']
            self.auto_close=self.connection_string['auto_close'].lower() in ['true']
        except Exception as e:
            log.error(f'''
connection_string must be:
'connection_string: host=xx.xx.xx.xx; port=502; unit_id=1; timeout=xx; auto_open=true; auto_close=true',
but got:
{connection_string}
''')
            raise e
        self.client = ModbusClient(host=self.host,
                                   port=self.port,
                                   unit_id=self.unit_id,
                                   auto_open=self.auto_open,
                                   auto_close=self.auto_close,
                                   timeout=self.timeout)
        # карта имя тега -> tag для операций записи (self.tags: list[(name, tag)] или dict)
        if isinstance(self.tags, dict):
            tag_items = self.tags.items()
        else:
            tag_items = self.tags or []
        self._tags_by_name = {key: tag for key, tag in tag_items}
        self.log.debug(self)

    def _source_parse(self, source):
        #source = 'C:0:10' | 'DI:0:10' | 'RI:0:10' | 'RH:0:10'
        sl = source.upper().split(':')
        if len(sl) != 3:
            raise ValueError(f'source wrong format: {sl}')
        if sl[0] not in ['C','DI', 'RI', 'RH']:
            raise ValueError(f'source wrong format: {sl}, must be in list: C, DI, RI, RH')
        try:
            sl[1] = int(sl[1])
        except:
            raise ValueError(f'source wrong format: {sl}, addr {sl[1]} must be int')
        try:
            sl[2] = int(sl[2])
        except:
            raise ValueError(f'source wrong format: {sl}, count {sl[2]} must be int')
        return sl
        
    def _read_coils(self, addr, count):
        return self.client.read_coils(addr, count)

    def _read_discrete_inputs(self, addr, count):
        return self.client.read_discrete_inputs(addr, count)

    def _read_input_registers(self, addr, count):
        return self.client.read_input_registers(addr, count)

    def _read_holding_registers(self, addr, count):
        return self.client.read_holding_registers(addr, count)

    def _read(self, source):
        try:
            sl = self._source_parse(source)
        except ValueError as e:
            self.log.error(f'Fail parse source: {source}, {e}')
            return None
        try:
            if sl[0] == 'C':
                return self._read_coils(sl[1], sl[2])
            elif sl[0] == 'DI':
                return self._read_discrete_inputs(sl[1], sl[2])
            elif sl[0] == 'RI':
                return self._read_input_registers(sl[1], sl[2])
            elif sl[0] == 'RH':
                return self._read_holding_registers(sl[1], sl[2])
        except Exception as e:
            return None
        
    def _write(self, source, value):
        #source = 'C:0:1' | 'RH:0:1' | 'RH:0:6'
        try:
            sl = self._source_parse(source)
        except ValueError as e:
            self.log.error(f'Fail parse source: {source}, {e}')
            return False
        try:
            if sl[0] == 'C':
                if sl[2] != 1:
                    self.log.error(f'coil write supports single address only: {source}')
                    return False
                return self.client.write_coil(sl[1], bool(value))
            elif sl[0] == 'RH':
                if sl[2] == 1:
                    return self.client.write_register(sl[1], int(value))
                else:
                    values = value if isinstance(value, (list, tuple)) else [value]
                    return self.client.write_registers(sl[1], [int(v) for v in values])
            else:
                self.log.error(f'write not supported for source type: {source}')
                return False
        except Exception as e:
            self.log.error(f'write error source={source}, value={value}: {e}')
            return False

    def open(self):
        self.log.debug(f'Opening connection to {self.host}:{self.port}')
        if not self.auto_open:
            self.client.open()

    def close(self):
        self.log.debug(f'Closing connection to {self.host}:{self.port}')
        if not self.auto_close:
            self.client.close()
        
    def read(self):
        self.log.debug(f'read cycle process start')

        for key, tag in self.tags:
            result_list = self._read(tag.source)
            status = 0
            if result_list is None:
                value = None
                status=-1
                self.log.error(f'fail read modbus address: {key}, {tag.source}')
            elif len(result_list) == 1:
                value = result_list[0]
            elif len(result_list) > 1:
                value = result_list
            else:
                value = result_list
            self.log.debug(f'read modbus address: {key}, {tag.source} and get value: {value}')
            tgv = TagValue(name=key, type_=tag.type_, status=status, value=value)
            self.read_queue.put(tgv)

        self.log.debug(f'read cycle processed')

    def write(self):
        self.log.debug(f'write cycle process start')
        if not self.is_read_only and self.write_queue is not None:
            while not self.write_queue.empty():
                value = self.write_queue.get()
                tag = self._tags_by_name.get(value.name)
                if tag is None:
                    self.log.error(f'write tag not found: {value.name}')
                    continue
                self.log.debug(f'write tag: {value.name} = {value.value}, source: {tag.source}')
                self._write(tag.source, value.value)
        self.log.debug(f'write cycle processed')

if __name__ == '__main__':
    log = logger.get_logger('ConnectorModbus') 
    log.info('test begin')    
    tags = {}
    read_queue = queue.Queue()
    write_queue = queue.Queue()
    
#    for i in range(1):
#        tag = Tag(name=f'tag_{i}', type_=TagType.STR, connector_name='modbus', source='RH:0:6')
#        tags[tag.name] = tag
        
    tag1 = Tag(name=f'tag_1', type_=TagType.INT, connector_name='modbus', source='RH:5:1')
    tags[tag1.name] = tag1

    tag2 = Tag(name=f'tag_2', type_=TagType.ARRAY, connector_name='modbus', source='RI:0:6')
    tags[tag2.name] = tag2

    tag3 = Tag(name=f'tag_3', type_=TagType.ARRAY, connector_name='modbus', source='C:0:4')
    tags[tag3.name] = tag3

    tag4 = Tag(name=f'tag_4', type_=TagType.ARRAY, connector_name='modbus', source='DI:0:4')
    tags[tag4.name] = tag4

    for key, tag in tags.items():
        write_queue.put(TagValue(tag=tag))
        
    connector = ConnectorModbus(name='modbus',
                                cycle=1,
                                connection_string='host=localhost; port=502; unit_id=2; timeout=1; auto_open=false; auto_close=false',
                                tags=tags,
                                read_queue=read_queue,
                                write_queue=write_queue)
    connector.run()
    log.info('test end')    
