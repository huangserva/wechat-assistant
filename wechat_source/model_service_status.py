"""Optional read-only same-origin inference slot status."""
import json
import urllib.request

def backend_slots(config):
    """Optional same-origin llama.cpp status; unknown providers proceed normally.
    Only processing flags are retained. No prompts or credentials are persisted.
    """
    endpoint=config.get('endpoint','')
    if not endpoint.endswith('/v1/chat/completions'):return 'unknown'
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self,*args,**kwargs):return None
    request=urllib.request.Request(endpoint[:-len('/v1/chat/completions')]+'/slots',headers={'Authorization':'Bearer '+config['api_key']} if config.get('api_key') else {})
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect).open(request,timeout=3) as response:
            slots=json.loads(response.read(65536))
        if not isinstance(slots,list) or not slots or any(not isinstance(s,dict) or type(s.get('is_processing')) is not bool for s in slots):return 'unknown'
        return 'busy' if all(s['is_processing'] for s in slots) else 'ready'
    except (OSError,ValueError):return 'unknown'
