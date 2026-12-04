import json
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum

class TagType(Enum):
    BOOL=0
    INT=1
    FLOAT=2
    DATETIME=3
    ARRAY=4
    STR=5

def get_tag_type(type_:str):
    if type_.lower() == 'bool':
        return TagType.BOOL
    if type_.lower() == 'int':
        return TagType.INT
    elif type_.lower() == 'float':
        return TagType.FLOAT
    elif type_.lower() == 'datetime':
        return TagType.DATETIME
    elif type_.lower() == 'array':
        return TagType.ARRAY
    elif type_.lower() == 'str':
        return TagType.STR
    else:
        raise Exception('Unsupport tag type')
    
def get_type_name(type_:TagType):
    if type_ is TagType.BOOL:
        return 'bool'
    elif type_ is TagType.INT:
        return 'int'
    elif type_ is TagType.FLOAT:
        return 'float'
    elif type_ is TagType.DATETIME:
        return 'datetime'
    elif type_ is TagType.ARRAY:
        return 'array'
    elif type_ is TagType.STR:
        return 'str'
    else:
        raise Exception('Unsupport tag type')    

def get_tag_value(type_, bool_value, int_value, float_value, var_value):
    if type_ == get_type_name(TagType.BOOL):
        return bool_value
    elif type_ == get_type_name(TagType.INT):
        return int_value
    elif type_ == get_type_name(TagType.FLOAT):
        return float_value
    elif type_ == get_type_name(TagType.DATETIME):
        return var_value
    elif type_ == get_type_name(TagType.ARRAY):
        return var_value
    if type_ == get_type_name(TagType.STR):
        return var_value
    else:
        raise Exception('Unsupport tag type')


@dataclass
class Tag:
    name: str = 'noname'
    type_: TagType = None
    source: str = None
    min_: float = None
    max_: float = None
    status: int = 0
    update_time: datetime = None
    value: object = None
    is_log: bool = False
    connector_name = None
    description: str = None

    def __init__(self, 
                 name, 
                 type_, 
                 source=None, 
                 min_=None, 
                 max_=None, 
                 connector_name=None, 
                 is_log=False, 
                 value=0, 
                 description=None):
        self.name = name
        self.type_ = type_
        self.source = source
        self.min_ = min_
        self.max_ = max_
        self.connector_name = connector_name
        self.is_log = is_log
        self.description = description
        self.__set_value(value)

    def __set_value(self, value:object):
        if self.type_ == TagType.BOOL:
            if not value:
                self.status = -1
                self.value = False
            else:
                self.value = bool(value)
        elif self.type_ == TagType.INT:
            if not value:
                self.status = -1
                self.value = 0
            else:
                self.value = int(value)
        elif self.type_ == TagType.FLOAT:
            if not value:
                self.status = -1
                self.value = 0.0
            else:
                self.value = float(value)
        elif self.type_ == TagType.DATETIME:
            self.value = value
        elif self.type_ == TagType.ARRAY:
            self.value = value
        elif self.type_ == TagType.STR:
            self.value = value
        else:
            raise Exception(f'Unsupport tag type: {self.type_}<>{type(value)}')
        
        # Проверим на ограничение
        if self.type_ in [TagType.INT, TagType.FLOAT]:
            if self.min_ is None or self.max_ is None or self.min_ == self.max_:
                return
            elif self.value < self.min_:
                self.value = self.min_
                self.status = -1
            elif self.value > self.max_:
                self.value = self.max_
                self.status = -1

    def set(self, value, status):
        self.status = status
        self.update_time = datetime.now(timezone.utc)
        self.__set_value(value)
        return TagValue(self)

    def toJSON(self):
        return json.dumps(
            self,
            default=lambda o: o.__dict__, 
            sort_keys=True,
            indent=4)
    
    def get_type_name(self):
        if self.type_ is TagType.BOOL:
            return 'bool'
        elif self.type_ is TagType.INT:
            return 'int'
        elif self.type_ is TagType.FLOAT:
            return 'float'
        elif self.type_ is TagType.DATETIME:
            return 'datetime'
        elif self.type_ is TagType.ARRAY:
            return 'array'
        elif self.type_ is TagType.STR:
            return 'str'
        else:
            raise Exception(f'Unsupport tag type: {self.type_}')
    
@dataclass
class TagValue:
    name: str = None
    type_: TagType = None
    is_log: bool = False
    status: int = 0
    update_time: datetime = None
    value: object = None

    def __init__(self, tag=None, name=None, type_=None, status=None, value=None):
        if isinstance(tag, Tag):
            self.name = tag.name
            self.type_ = tag.type_
            self.status = tag.status
            self.update_time = tag.update_time
            self.is_log = tag.is_log
            if tag.type_ == TagType.BOOL:
                self.value = bool(tag.value)
            elif tag.type_ == TagType.INT:
                self.value = int(tag.value)
            elif tag.type_ == TagType.FLOAT:
                self.value = float(tag.value)
            elif tag.type_ == TagType.DATETIME:
                self.value = tag.value
            elif tag.type_ == TagType.ARRAY:
                self.value = tag.value
            elif tag.type_ == TagType.STR:
                self.value = tag.value
            else:                
                raise Exception(f'Unsupport tag type: {tag.type}')
        else:
            self.name = name
            self.type_ = type_
            self.status = status
            self.update_time = datetime.now(timezone.utc)
            self.value = value
            
