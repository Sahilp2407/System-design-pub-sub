

from dataclasses import dataclass, field
import time
import uuid


@dataclass
class Message:
    topic: str                                  
    value: dict                                  
    key: str = None                              
    message_id: str = field(default_factory=lambda: str(uuid.uuid4())[:8])
    timestamp: float = field(default_factory=time.time)
    partition: int = None                       
    offset: int = None                           
