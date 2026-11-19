"""Standalone result CLI and independent Radar job control; no host import or keys."""
import argparse
import json
import urllib.error
import urllib.parse
import urllib.request
from .results import ResultReader


def main():
    parser = argparse.ArgumentParser(description='微信来源结果与覆盖状态；只读已有缓存，无模型调用')
    parser.add_argument('--workspace', required=True, help='已配置的共享结果工作目录')
    parser.add_argument('--base', default='http://127.0.0.1:3000', help='微信雷达本机接口，仅 run/job 使用')
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('status')
    result = commands.add_parser('results')
    result.add_argument('--kind', choices=['clues', 'topics', 'knowledge', 'profile'], default='clues')
    result.add_argument('--category', default='')
    result.add_argument('--query', default='')
    result.add_argument('--offset', type=int, default=0)
    result.add_argument('--limit', type=int, default=30)
    run = commands.add_parser('run', help='触发已配置的任务；不创建任务或改变模型与范围')
    run.add_argument('--kind', choices=['clues', 'radar'], required=True)
    job = commands.add_parser('job', help='读取独立来源任务的实际执行回执')
    job.add_argument('run_id')
    quarantine = commands.add_parser('quarantine', help='查看被隔离、不再每小时重放的雷达批次；只读')
    quarantine.add_argument('--limit', type=int, default=50)
    retry = commands.add_parser('retry', help='把隔离的雷达资料重新排队；不删除原文或已有结果')
    retry.add_argument('--document', action='append', required=True, help='隔离资料编号，可重复给出')
    args = parser.parse_args()
    reader = ResultReader(args.workspace)
    try:
        if args.command in ('run','job','retry'):
            base = urllib.parse.urlsplit(args.base)
            if base.scheme != 'http' or base.hostname not in ('127.0.0.1','localhost','::1') or base.username or base.password or base.path not in ('','/') or base.query or base.fragment:
                raise ValueError('任务触发地址须为本机 HTTP 地址')
            origin = urllib.parse.urlunsplit((base.scheme,base.netloc,'','',''))
            class NoRedirect(urllib.request.HTTPRedirectHandler):
                def redirect_request(self,*args,**kwargs): return None
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect)
            if args.command == 'job' and (len(args.run_id)!=32 or any(c not in '0123456789abcdef' for c in args.run_id)):raise ValueError('运行编号无效')
            if args.command=='run':path,body='/api/source/run',json.dumps({'kind':args.kind}).encode()
            elif args.command=='job':path,body='/api/source/jobs/'+args.run_id,None
            else:path,body='/api/source/radar-quarantine/retry',json.dumps({'document_ids':args.document}).encode()
            request = urllib.request.Request(origin+path,data=body,headers={'Origin':origin,'X-Article-Studio':'1','X-Wechat-Source':'1','Content-Type':'application/json'})
            try:
                with opener.open(request,timeout=15) as response: payload=json.loads(response.read(1000000))
            except urllib.error.HTTPError as exc:
                error=json.loads(exc.read(10000)); exc.close()
                raise ValueError(error.get('error','任务触发失败')) from None
            if payload.get('schema')!='wechat-source/v1' or payload.get('owner')!='wechat-assistant':
                raise ValueError('任务回执格式无效')
            if args.command in ('run','job') and not payload.get('run_id'):raise ValueError('任务回执格式无效')
        elif args.command=='quarantine':
            payload = reader.radar_quarantine(args.limit)
        else:
            payload = reader.status() if args.command == 'status' else reader.results(args.kind, args.query, args.category, args.offset, args.limit)
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(payload, ensure_ascii=False))
    return 0 if args.command in ('run','job','retry') or payload['available'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
