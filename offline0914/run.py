import json, re, time, sys
from decimal import Decimal
from pathlib import Path
from scripts.recover_szse_etf_history import RequestBudget, _historical_response

day='2026-09-14'
codes=Path('offline0914/codes.txt').read_text().splitlines()
assert len(codes)==len(set(codes))==706 and all(re.fullmatch('1[0-9]{5}', c) for c in codes)
sample=[codes[0],codes[350],codes[-1]]
out=Path('capture')
out.mkdir()
budget=RequestBudget(710,1.5,max_response_bytes=100000,max_total_response_bytes=96805754,max_duration_seconds=1720)
budget.report_path=out/'budget.json'
budget.host_order=lambda: ('www.szse.cn',)
def validate(c,p):
    assert p['request']==dict(code=c,start=day,end=day)
    r=p['response'][0]
    m=r['metadata']
    assert m['catalogid']=='fund_jjgm' and '万份' in m['cols']['current_size']
    assert [x['defaultValue'] for x in m['conditions']]==[c,day,day]
    assert int(m['recordcount'])==len(r['data'])<=1
    if r['data']:
        row,=r['data']
        assert row['fund_code']==c and row['size_date']==day and row['security_short_name'].strip()
        assert Decimal(str(row['current_size']).replace(',',''))>0
    return bool(r['data'])
def get(c):
    f=out/(c+'.json')
    assert not f.exists()
    _,p=_historical_response(c,day,day,budget=budget)
    actual=validate(c,p)
    with f.open('x') as dest: json.dump(p,dest,separators=(',',':'),ensure_ascii=False)
    return actual
if __name__=='__main__':
    try:
        hits=[get(c) for c in sample]
        if not all(hits):raise ValueError('sample missing')
        print('Three samples verified',flush=True)
        for i,c in enumerate([c for c in codes if c not in sample],1):
            get(c)
            if i%50==0:print('verified',i+3,flush=True)
        assert len(list(out.glob('1*.json')))==706
    except Exception as e:
        print('Stopped',type(e).__name__,re.findall(r'exit=[0-9]+|timeout|invalid_json',str(e)),flush=True)
        sys.exit(1)
    finally:
        print('requests',budget.request_count,'bytes',budget.response_bytes,'unknown',len(budget.pending_responses),flush=True)
