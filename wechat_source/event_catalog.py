"""Source/event declarations. No executor, command, endpoint or secret is user input."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

ZONE = ZoneInfo('Asia/Shanghai')
SOURCE = 'wechat'
NAMES = {1:'同步存档',2:'抽取链接',3:'识别商单',4:'跟进商单',5:'热点话题',6:'工具和新技术',
         7:'知识干货',8:'个人总结/本人画像',9:'复核补漏',10:'晨报',11:'待办与约定',12:'人脉与关系',13:'群价值评估'}
KEYS = ('','archive','links','opportunities','deal_followup','topics','tools','knowledge','self_profile',
        'review','morning','commitments','relationships','source_value')
GROUPS = {1:'基础',2:'基础',3:'钱',4:'钱',11:'钱',5:'内容',6:'内容',7:'内容',8:'自己',9:'自己',12:'自己',13:'汇总',10:'汇总'}
SUGGEST = {1:'每小时',2:'随同步',3:'每小时',4:'每4小时',5:'每小时',6:'每小时',7:'每天深夜',8:'每天深夜',9:'每天深夜',10:'每天早上',11:'每小时',12:'每天',13:'每周'}
DESCRIPTIONS = {1:'同步一次原文并建立本机索引',2:'抽取群聊与私聊分享链接；私聊只保存在私密索引',3:'发现面向本人的具体合作邀约',4:'核对交付、到账、冲突和新证据',5:'整理具体讨论话题',6:'提取可使用的工具、项目和新技术',7:'沉淀可追溯的知识和方法',8:'只依据本人发言总结偏好',9:'复核已处理会话并保留独立检查点',10:'汇总已完成的微信线索；不替代上游识别',11:'第三期提供',12:'第三期提供',13:'第三期提供'}


def catalog():
    return {'version':1,'sources':[{'id':SOURCE,'name':'微信','available':True}],
            'events':[{'id':n,'key':KEYS[n],'name':NAMES[n],'group':GROUPS[n],
                       'sources':[SOURCE],'available':n<=10,'mandatory':n in (1,2),
                       'dependencies':[] if n==1 else [1] if n==2 else [1,2],
                       'suggested_frequency':SUGGEST[n],'description':DESCRIPTIONS[n]}
                      for n in (1,2,3,4,11,5,6,7,8,9,12,13,10)]}


def validate_events(source, values):
    if source != SOURCE:raise ValueError('信息源尚未接入')
    if not isinstance(values,list) or not 1<=len(values)<=13 or any(type(n) is not int for n in values):
        raise ValueError('请至少选择一个有效事件')
    if len(set(values))!=len(values):raise ValueError('事件编号不能重复')
    if any(n not in NAMES for n in values):raise ValueError('未知事件编号')
    if any(n>10 for n in values):raise ValueError('该事件第三期提供，当前不可启用')
    return sorted(set(values)|{1,2})


def minute(value, *, end=False):
    if not isinstance(value,str):raise ValueError('时间段须使用 HH:MM')
    if end and value=='24:00':return 1440
    import re
    if not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d',value):raise ValueError('时间段须使用 HH:MM')
    h,m=map(int,value.split(':'));return h*60+m


def validate_window(value):
    if value is None:return None
    if not isinstance(value,dict) or set(value)-{'start','end','timezone'}:raise ValueError('时间段字段无效')
    if value.get('timezone','Asia/Shanghai')!='Asia/Shanghai':raise ValueError('时间段统一使用北京时间')
    a=minute(value.get('start'));b=minute(value.get('end'),end=True)
    if a==b:raise ValueError('时间段起止不能相同')
    return {'start':value['start'],'end':value['end'],'timezone':'Asia/Shanghai'}


def in_window(task, now):
    """Half-open windows; an overnight after-midnight portion belongs to prior day."""
    current=datetime.fromtimestamp(now,ZONE);v=validate_window(task.get('window'))
    point=current.hour*60+current.minute
    if v:
        a=minute(v['start']);b=minute(v['end'],end=True)
        inside=a<=point<b if a<b else point>=a or point<b
        owner=current-timedelta(days=1) if a>b and point<b else current
    else:inside=True;owner=current
    return inside and owner.weekday() in task.get('weekdays',list(range(7)))


def validate_task(task):
    if task.get('kind')!='source_events':raise ValueError('编排任务类型无效')
    result=dict(task)
    result['events']=validate_events(task.get('source'),task.get('events'))
    result['window']=validate_window(task.get('window'))
    if type(task.get('timeout')) is not int or not 5<=task['timeout']<=1800 or task.get('allow_commands'):
        raise ValueError('编排任务执行配置无效')
    if not isinstance(task.get('weekdays'),list) or not task['weekdays'] or any(type(n) is not int or n not in range(7) for n in task['weekdays']):
        raise ValueError('请选择有效执行日')
    return result


def private_route_allowed(config,profile_id,tasks):
    """Reuse the registered WeChat route; never accept an endpoint override.

    The original tasks remain registered while disabled after a switch. On a
    fresh isolated installation with no legacy model, allow a loopback API.
    """
    from urllib.parse import urlsplit
    known={t.get('profile_id') for t in tasks if t.get('kind') in ('wechat_clues','wechat_radar') and t.get('profile_id')}
    if profile_id in known:return True
    try:host=urlsplit(config.get('endpoint','')).hostname
    except ValueError:return False
    return not known and host in ('127.0.0.1','localhost','::1')
