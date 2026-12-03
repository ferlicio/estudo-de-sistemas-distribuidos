"""Distributed Weather Analytics — Python 3.9+, somente biblioteca padrão."""
import argparse
import calendar
import datetime as dt
import json
import math
import os
import random
import socket
import subprocess
import sys
import webbrowser
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent
YEAR = 2024
LEASE = 8
PRESENTATION_DELAY = 0.65
PORT = 8000
LAN_IPS = []
LOCAL_LIMIT = 6
LOCAL_LOCK = threading.Lock()
LOCAL_PROCESSES = {}
LOCAL_SEQUENCE = 0
LOCAL_CLOSING = False
CITIES = [('São Paulo',-23.55,-46.63),('Rio de Janeiro',-22.91,-43.17),('Curitiba',-25.43,-49.27),('Recife',-8.05,-34.88),('Brasília',-15.79,-47.88),('Manaus',-3.12,-60.02)]
CACHE = ROOT / 'cache-open-meteo-2024.json'
FIELDS = ('temperature_2m','precipitation')
LOCK = threading.Lock()
STATE = dict(phase='idle', source=None, error=None, tasks={}, workers={}, events=[], recovered=0, started=None, elapsed=None, presentation=False)


def request(url, data=None, timeout=12):
    body = None if data is None else json.dumps(data, allow_nan=False).encode()
    req = urllib.request.Request(url, data=body, headers={'Content-Type':'application/json','User-Agent':'DWA-academic/1.0'})
    with urllib.request.urlopen(req, timeout=timeout) as res:
        return json.load(res)


def live_data():
    if CACHE.exists():
        try:
            data = json.loads(CACHE.read_text(encoding='utf-8'))
            if len(data) == len(CITIES) and all(len(x['time']) == 8784 and all(len(x[k]) == 8784 for k in FIELDS) for x in data):
                return data, 'Open-Meteo (cache local)'
        except (OSError, ValueError, KeyError, TypeError):
            pass
    params = dict(latitude=','.join(str(c[1]) for c in CITIES), longitude=','.join(str(c[2]) for c in CITIES), start_date=f'{YEAR}-01-01', end_date=f'{YEAR}-12-31', hourly=','.join(FIELDS), timezone='GMT')
    result = request('https://archive-api.open-meteo.com/v1/archive?' + urllib.parse.urlencode(params), timeout=60)
    if not isinstance(result,list) or len(result)!=len(CITIES):
        raise ValueError('A API não retornou as seis localidades esperadas.')
    data = [x['hourly'] for x in result]
    if not all(len(x['time']) == 8784 and all(len(x[k]) == 8784 for k in FIELDS) for x in data):
        raise ValueError('Séries horárias incompletas.')
    try:
        CACHE.write_text(json.dumps(data, ensure_ascii=False), encoding='utf-8')
    except OSError:
        pass
    return data, 'Open-Meteo (dados históricos)'


def demo_data():
    rng = random.Random(2024)
    times = [(dt.datetime(YEAR,1,1)+dt.timedelta(hours=i)).isoformat(timespec='minutes') for i in range(8784)]
    data = []
    for _,lat,_ in CITIES:
        temp, rain = [], []
        for i in range(len(times)):
            base = 29-abs(lat)*0.25
            season = 3*math.cos(2*math.pi*i/8784)
            daily = 4*math.sin(2*math.pi*(i%24-8)/24)
            temp.append(round(base+season+daily+rng.uniform(-3,3),1))
            rain.append(round(rng.uniform(0,8),1) if rng.random()<0.08 else 0)
        data.append({'time':times, 'temperature_2m':temp, 'precipitation':rain})
    return data, 'DEMONSTRAÇÃO — dados sintéticos (não meteorologia real)'


def event(message):
    STATE['events'].append(time.strftime('%H:%M:%S')+'  '+message)
    STATE['events'] = STATE['events'][-150:]


def prepare(mode, presentation):
    try:
        data, source = live_data() if mode=='live' else demo_data()
        tasks = {}
        for (city,_,_), series in zip(CITIES,data):
            offset=0
            for month in range(1,13):
                end=offset+calendar.monthrange(YEAR,month)[1]*24
                key=f'{city}-{month:02d}'
                tasks[key] = dict(id=key, city=city, month=month, temperature=series['temperature_2m'][offset:end], rain=series['precipitation'][offset:end], status='pending', attempt=0, presentation=presentation)
                offset=end
        with LOCK:
            STATE.update(phase='running', source=source, tasks=tasks, started=time.monotonic())
            event(f'{len(tasks)} tarefas prontas para processamento.')
    except Exception as exc:
        with LOCK:
            STATE.update(phase='error', error=str(exc))
            event('Falha na coleta. Use a demonstração offline ou tente novamente.')


def start(mode, presentation=False):
    presentation = bool(presentation and mode == 'demo')
    with LOCK:
        if STATE['phase'] in ('loading','running'):
            return False
        STATE.update(phase='loading', source=None, error=None, tasks={}, events=[], recovered=0, started=None, elapsed=None, presentation=presentation)
        event('Preparando dados da API...' if mode=='live' else 'Preparando dados sintéticos...')
    threading.Thread(target=prepare,args=(mode,presentation),daemon=True).start()
    return True


def recover():
    now=time.monotonic()
    for task in STATE['tasks'].values():
        if task['status']=='assigned' and task['deadline']<=now:
            task['status']='pending'
            STATE['recovered']+=1
            event(f"Tarefa recuperada: {task['id']} (de {task['worker']}).")


def claim(worker):
    with LOCK:
        now=time.monotonic()
        if worker not in STATE['workers'] or now-STATE['workers'][worker]>LEASE:
            event(f'{worker} conectado.')
        STATE['workers'][worker]=now
        recover()
        for task in STATE['tasks'].values():
            if task['status']=='pending':
                token=uuid.uuid4().hex
                task.update(status='assigned',worker=worker,token=token,deadline=now+LEASE,attempt=task['attempt']+1)
                event(f"{worker} recebeu {task['id']}.")
                return {k:task[k] for k in ('id','city','month','temperature','rain','token','presentation')}
        return None


def calculate(task):
    temps=[x for x in task['temperature'] if x is not None and math.isfinite(x)]
    rain=[x for x in task['rain'] if x is not None and math.isfinite(x)]
    return dict(count=len(temps), temp_sum=sum(temps), min=min(temps) if temps else None, max=max(temps) if temps else None, rain_sum=sum(rain), rain_count=len(rain))


def complete(data):
    with LOCK:
        recover()
        task=STATE['tasks'].get(data['id'])
        if not task or task.get('token')!=data['token'] or task.get('worker')!=data['worker']:
            return False
        if task['status']=='done':
            return True
        if task['status']!='assigned':
            return False
        task.update(status='done', result=data['result'])
        STATE['workers'][data['worker']]=time.monotonic()
        event(f"{data['worker']} concluiu {task['id']}.")
        if all(t['status']=='done' for t in STATE['tasks'].values()):
            STATE.update(phase='done',elapsed=round(time.monotonic()-STATE['started'],3))
            event('Análise concluída.')
        return True


def snapshot():
    with LOCK:
        recover()
        tasks=list(STATE['tasks'].values())
        done=[t for t in tasks if t['status']=='done']
        counts=Counter(t['worker'] for t in done)
        now=time.monotonic()
        cities=[]
        for city,_,_ in CITIES:
            rows=[t['result'] for t in done if t['city']==city]
            if not rows: continue
            count=sum(r['count'] for r in rows)
            lows=[r['min'] for r in rows if r['min'] is not None]
            highs=[r['max'] for r in rows if r['max'] is not None]
            cities.append(dict(city=city, months=len(rows), mean=round(sum(r['temp_sum'] for r in rows)/count,2) if count else None, minimum=min(lows) if lows else None, maximum=max(highs) if highs else None, rain=round(sum(r['rain_sum'] for r in rows),2) if any(r['rain_count'] for r in rows) else None, count=count))
        return dict(presentation=STATE['presentation'], port=PORT, addresses=LAN_IPS, tasks=[dict(id=t['id'], city=t['city'], month=t['month'], status=t['status'], worker=t.get('worker') if t['status']!='pending' else None, attempt=t['attempt']) for t in tasks], phase=STATE['phase'], source=STATE['source'],error=STATE['error'],total=len(tasks),done=len(done),pending=sum(t['status']=='pending' for t in tasks),assigned=sum(t['status']=='assigned' for t in tasks),recovered=STATE['recovered'],elapsed=STATE['elapsed'],workers=[dict(name=w,online=now-last<=LEASE,done=counts[w],working=sum(t['status']=='assigned' and t['worker']==w for t in tasks)) for w,last in STATE['workers'].items()],cities=cities,events=STATE['events'][-100:])


def managed_workers():
    with LOCAL_LOCK:
        return [name for name, process in LOCAL_PROCESSES.items() if process.poll() is None]


def launch_local():
    global LOCAL_SEQUENCE
    with LOCAL_LOCK:
        if LOCAL_CLOSING:
            raise ValueError('Coordenador encerrando.')
        for name, process in list(LOCAL_PROCESSES.items()):
            if process.poll() is not None:
                del LOCAL_PROCESSES[name]
        if len(LOCAL_PROCESSES) >= LOCAL_LIMIT:
            raise ValueError(f'Limite de {LOCAL_LIMIT} workers locais.')
        LOCAL_SEQUENCE += 1
        name = f'Local-{LOCAL_SEQUENCE}'
        # No Windows, cada processo possui seu próprio console. O Popen continua
        # apontando diretamente para o worker, permitindo encerrá-lo pelo painel.
        options = {'creationflags': subprocess.CREATE_NEW_CONSOLE} if os.name == 'nt' else {}
        process = subprocess.Popen([sys.executable, str(ROOT/'dwa.py'), 'worker', f'http://127.0.0.1:{PORT}', '--name', name, '--managed'], **options)
        LOCAL_PROCESSES[name] = process
        return name


def terminate_process(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def stop_local():
    with LOCAL_LOCK:
        active = [name for name, process in LOCAL_PROCESSES.items() if process.poll() is None]
        if not active:
            raise ValueError('Nenhum worker local para encerrar.')
        name = active[-1]
        terminate_process(LOCAL_PROCESSES[name])
        del LOCAL_PROCESSES[name]
    # A tarefa permanece atribuída até a concessão expirar, como numa falha de rede.
    with LOCK:
        if name in STATE['workers']:
            STATE['workers'][name] = time.monotonic() - LEASE - 1
        event(f'{name} encerrado pelo painel.')
    return name


def shutdown_local():
    global LOCAL_CLOSING
    with LOCAL_LOCK:
        LOCAL_CLOSING = True
        for process in LOCAL_PROCESSES.values():
            terminate_process(process)
        LOCAL_PROCESSES.clear()


class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def send_data(self, data, status=200, kind='application/json; charset=utf-8'):
        raw=json.dumps(data,ensure_ascii=False,allow_nan=False).encode() if kind.startswith('application/json') else data
        self.send_response(status); self.send_header('Content-Type',kind); self.send_header('Content-Length',str(len(raw))); self.send_header('Cache-Control','no-store'); self.end_headers(); self.wfile.write(raw)
    def local_controls(self, require_origin=False):
        # O navegador do coordenador é o único autorizado a iniciar processos.
        host = self.headers.get('Host', '')
        allowed = {f'localhost:{PORT}', f'127.0.0.1:{PORT}'}
        if self.client_address[0] != '127.0.0.1' or host not in allowed:
            return False
        origin = self.headers.get('Origin')
        if require_origin and origin != 'http://' + host:
            return False
        return True

    def do_GET(self):
        if self.path=='/': self.send_data((ROOT/'index.html').read_bytes(),kind='text/html; charset=utf-8')
        elif self.path=='/api/status':
            status = snapshot()
            status.update(local_controls=self.local_controls(), local_workers=managed_workers(), local_limit=LOCAL_LIMIT)
            self.send_data(status)
        else: self.send_data({'error':'Não encontrado'},404)
    def do_POST(self):
        try:
            if self.path in ('/api/local/start', '/api/local/stop') and not self.local_controls(require_origin=True):
                self.send_data({'error':'Use o painel local em http://localhost:'+str(PORT)},403)
                return
            size=int(self.headers.get('Content-Length','0'))
            if not 0<size<=100000: raise ValueError('Tamanho inválido')
            data=json.loads(self.rfile.read(size))
            if self.path=='/api/start':
                if data['mode'] not in ('live','demo'): raise ValueError('Modo inválido')
                self.send_data({'ok':start(data['mode'], data.get('presentation', False))})
            elif self.path=='/api/local/start':
                self.send_data({'ok':True,'name':launch_local()})
            elif self.path=='/api/local/stop':
                self.send_data({'ok':True,'name':stop_local()})
            elif self.path=='/api/claim': self.send_data({'task':claim(str(data['worker'])[:80])})
            elif self.path=='/api/result': self.send_data({'ok':complete(data)})
            else: self.send_data({'error':'Não encontrado'},404)
        except (ValueError, KeyError, TypeError) as exc: self.send_data({'error':str(exc)},400)
        except OSError as exc: self.send_data({'error':str(exc)},500)


def run_worker(url,name,fail_once=False,managed=False):
    url=url.rstrip('/')
    if '://' not in url: url='http://'+url
    if os.name == 'nt':
        import ctypes
        ctypes.windll.kernel32.SetConsoleTitleW('DWA - '+name)

    def log(message):
        print(f"[{time.strftime('%H:%M:%S')}] [{name}] {message}",flush=True)

    print('='*60,flush=True)
    print(f'DISTRIBUTED WEATHER ANALYTICS | WORKER {name}',flush=True)
    print(f'Computador: {socket.gethostname()} | PID: {os.getpid()}',flush=True)
    print(f'Coordenador: {url}',flush=True)
    print('Ctrl+C ou feche esta janela para encerrar o worker.',flush=True)
    print('='*60,flush=True)
    connected=False
    idle=False
    last_contact=time.monotonic()
    while True:
        try:
            task=request(url+'/api/claim',{'worker':name})['task']
            last_contact=time.monotonic()
            if not connected:
                log('Conectado ao coordenador via HTTP.')
                connected=True
            if not task:
                if not idle:
                    log('Aguardando tarefas...')
                    idle=True
                time.sleep(.35)
                continue
            idle=False
            log(f"Tarefa recebida: {task['id']} | {len(task['temperature'])} registros horários")
            if fail_once:
                log('Falha simulada: encerrando antes de devolver o resultado.')
                return
            if task.get('presentation'):
                time.sleep(PRESENTATION_DELAY)  # Cadência didática; não é benchmark.
            result=calculate(task)
            mean=f"{result['temp_sum']/result['count']:.2f} °C" if result['count'] else 'sem dados'
            low=f"{result['min']:.1f} °C" if result['min'] is not None else 'sem dados'
            high=f"{result['max']:.1f} °C" if result['max'] is not None else 'sem dados'
            rain=f"{result['rain_sum']:.2f} mm" if result['rain_count'] else 'sem dados'
            log(f"Calculado: média {mean} | mín. {low} | máx. {high} | chuva {rain}")
            accepted=request(url+'/api/result',dict(id=task['id'],token=task['token'],worker=name,result=result))['ok']
            last_contact=time.monotonic()
            log('Resultado enviado e aceito pelo coordenador.' if accepted else 'Tarefa expirada; resultado descartado.')
        except (OSError, ValueError, urllib.error.URLError) as exc:
            connected=False
            idle=False
            if managed and time.monotonic()-last_contact>=15:
                log('Coordenador indisponível há 15 segundos ou mais. Encerrando worker local.')
                return
            log(f'Conexão indisponível: {exc}. Tentando novamente...')
            time.sleep(2)


def lan_addresses():
    """Endereços candidatos; VPN e adaptadores virtuais podem aparecer."""
    try:
        addresses = {item[4][0] for item in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET)}
        return sorted(ip for ip in addresses if not ip.startswith(('127.', '169.254.')) and ip != '0.0.0.0')
    except OSError:
        return []


def main():
    global PORT, LAN_IPS
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='role',required=True)
    p=sub.add_parser('server'); p.add_argument('--port',type=int,default=8000)
    p.add_argument('--open-browser',action='store_true'); p.add_argument('--local-worker',action='store_true')
    p=sub.add_parser('worker'); p.add_argument('url'); p.add_argument('--name',default=socket.gethostname()); p.add_argument('--fail-once',action='store_true'); p.add_argument('--managed',action='store_true',help=argparse.SUPPRESS)
    args=parser.parse_args()
    try:
        if args.role=='server':
            server=ThreadingHTTPServer(('0.0.0.0',args.port),Handler)
            PORT=server.server_address[1]
            LAN_IPS=lan_addresses()
            url=f'http://localhost:{PORT}'
            print(f'Painel: {url}',flush=True)
            print('IPs para outros PCs: '+(', '.join(LAN_IPS) or 'consulte ipconfig'),flush=True)
            try:
                if args.local_worker:
                    launch_local()
                if args.open_browser:
                    threading.Thread(target=webbrowser.open,args=(url,),daemon=True).start()
                server.serve_forever()
            finally:
                server.server_close()
                shutdown_local()
        else: run_worker(args.url,args.name,args.fail_once,args.managed)
    except KeyboardInterrupt: pass

if __name__=='__main__': main()
