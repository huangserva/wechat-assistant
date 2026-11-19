"""Stable source classification and validation primitives, independent of host code."""
import hashlib
import json
CATEGORIES={'business':'商单','technology':'新技术','topics':'热点话题','projects':'项目进展','other':'其他'}
def digest(value):return hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True).encode()).hexdigest()
def text(value,label,maximum,required=False):
    if not isinstance(value,str) or '\x00' in value or len(value)>maximum:raise ValueError(f'{label}须为文字，最多 {maximum} 字')
    value=value.strip()
    if required and not value:raise ValueError(f'请填写{label}')
    return value
