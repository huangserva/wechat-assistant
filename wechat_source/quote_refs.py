"""Exact, batch-local quote mapping. Source spans are never rewritten."""
import re
import unicodedata


def normalized_quote(value):
    # NFKC is deliberately limited to punctuation: letters, digits, ligatures,
    # zero-width characters and semantic differences must remain different.
    chars=[]
    for char in value:
        converted=unicodedata.normalize('NFKC',char)
        chars.append(converted if unicodedata.category(char).startswith('P') and unicodedata.east_asian_width(char) in ('F','H') else char)
    return re.sub(r'\s+',' ',''.join(chars)).strip()


def quote_ref(value,refs,stats=None):
    source_id=None
    reference_form=True
    if isinstance(value,dict):
        if set(value)=={'ref'}:value=value['ref']
        elif set(value)=={'text'}:value=value['text'];reference_form=False
        elif set(value)=={'id','text'}:
            source_id=value['id'];value=value['text'];reference_form=False
            if not isinstance(source_id,str):raise ValueError('手抄引用资料编号无效')
        else:raise ValueError('手抄引用字段无效')
    if not isinstance(value,str) or not value.strip():raise ValueError('手抄引用必须为非空文字')
    if reference_form and value in refs:return value
    # An unknown numbered reference is not a quote, even if a message says e99.
    if reference_form and re.fullmatch(r'e\d+',value):raise ValueError('模型引用了本批之外的证据编号')
    target=normalized_quote(value)
    hits=[key for key,ref in refs.items() if normalized_quote(ref['text'])==target]
    if not hits:raise ValueError('手抄引用未精确命中本批 evidence')
    if len(hits)!=1:raise ValueError('手抄引用在本批 evidence 多处命中，不能唯一定位')
    key=hits[0]
    if source_id is not None and source_id!=refs[key]['id']:raise ValueError('手抄引用资料编号与本批 evidence 不一致')
    if stats is not None:stats['quote_mapped']=stats.get('quote_mapped',0)+1
    return key
