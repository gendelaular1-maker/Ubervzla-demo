"""UBERVZLA demo. Synthetic data only; single instance SQLite."""
import os, sqlite3, time, secrets, hashlib, hmac, math, threading, json
from datetime import date, datetime, timezone
from contextlib import contextmanager, asynccontextmanager
from pathlib import Path
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import FileResponse, JSONResponse, HTMLResponse
from pydantic import BaseModel, Field

BASE=Path(__file__).parent
DB=os.getenv('UBERVZLA_FOUNDATION_DB',str(BASE/'foundation.db'))
TTL=int(os.getenv('OFFER_SECONDS','25'))
ACTIVE=('accepted','arrived','in_progress')
GPS_TTL=45
GPS_RADIUS_KM=30
SERVICES={'car':'car','moto':'moto','delivery':'any','parcel':'any'}
PRICES={'car':4.0,'moto':2.5,'delivery':3.5,'parcel':3.0}
POINTS={'El Viñedo':(10.2115,-68.0068),'La Trigaleña':(10.2222,-67.9903),'Prebo':(10.2128,-68.0230),'San José':(10.1984,-68.0071),'Guaparo':(10.2372,-68.0105)}

def connect():
 c=sqlite3.connect(DB,timeout=15); c.row_factory=sqlite3.Row; c.execute('PRAGMA foreign_keys=ON'); return c
@contextmanager
def tx():
 c=connect()
 try:
  c.execute('BEGIN IMMEDIATE'); yield c; c.commit()
 except: c.rollback(); raise
 finally: c.close()
def init():
 Path(DB).parent.mkdir(parents=True,exist_ok=True)
 with connect() as c:
  c.executescript('''PRAGMA journal_mode=WAL;
 CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, name TEXT, login TEXT UNIQUE, pw TEXT, role TEXT, vehicle TEXT, zone TEXT, online INTEGER DEFAULT 0, last_seen REAL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, uid INTEGER REFERENCES users(id), expiry REAL);
 CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, customer INTEGER REFERENCES users(id), service TEXT, pickup TEXT, destination TEXT, price REAL, status TEXT, driver INTEGER REFERENCES users(id), deadline REAL, created REAL, updated REAL);
 CREATE TABLE IF NOT EXISTS attempts(order_id INTEGER REFERENCES orders(id), driver INTEGER REFERENCES users(id), result TEXT, PRIMARY KEY(order_id,driver));
 CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, order_id INTEGER REFERENCES orders(id), event TEXT, ts REAL);
 CREATE TABLE IF NOT EXISTS shops(uid INTEGER PRIMARY KEY REFERENCES users(id), category TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS products(id INTEGER PRIMARY KEY, merchant INTEGER REFERENCES shops(uid), name TEXT NOT NULL, price_cents INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS shop_orders(order_id INTEGER PRIMARY KEY REFERENCES orders(id), merchant INTEGER REFERENCES shops(uid), product_name TEXT, product_cents INTEGER);
 CREATE TABLE IF NOT EXISTS driver_reviews(uid INTEGER PRIMARY KEY REFERENCES users(id), status TEXT NOT NULL DEFAULT 'pending', submitted INTEGER NOT NULL DEFAULT 0, checks TEXT NOT NULL DEFAULT '{}', expires REAL NOT NULL DEFAULT 0, updated REAL NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS review_audit(id INTEGER PRIMARY KEY, uid INTEGER REFERENCES users(id), decision TEXT NOT NULL, checks TEXT NOT NULL, ts REAL NOT NULL);
 CREATE TABLE IF NOT EXISTS demo_face_challenges(token TEXT PRIMARY KEY, uid INTEGER REFERENCES users(id), purpose TEXT, expiry REAL, binding TEXT, cents INTEGER DEFAULT 0);
 CREATE TABLE IF NOT EXISTS demo_face_sessions(token TEXT PRIMARY KEY);
 CREATE TABLE IF NOT EXISTS driver_passkeys(id BLOB PRIMARY KEY, uid INTEGER NOT NULL REFERENCES users(id), pubkey BLOB NOT NULL, sign_count INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS passkey_requests(id TEXT PRIMARY KEY, uid INTEGER NOT NULL REFERENCES users(id), purpose TEXT NOT NULL, challenge BLOB NOT NULL, expires REAL NOT NULL, binding TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS demo_withdrawals(id INTEGER PRIMARY KEY, uid INTEGER REFERENCES users(id), cents INTEGER, ts REAL);
 CREATE INDEX IF NOT EXISTS orders_status ON orders(status,created);
 CREATE TABLE IF NOT EXISTS driver_gps(uid INTEGER PRIMARY KEY REFERENCES users(id), lat REAL, lon REAL, accuracy REAL, seen REAL);
 CREATE TABLE IF NOT EXISTS order_gps(oid INTEGER PRIMARY KEY REFERENCES orders(id), plat REAL, plon REAL, dlat REAL, dlon REAL);

 ''')
  for table in ('users','orders'):
   if 'gps_mode' not in {r['name'] for r in c.execute(f'PRAGMA table_info({table})')}:
    c.execute(f"ALTER TABLE {table} ADD COLUMN gps_mode INTEGER NOT NULL DEFAULT 0")
   if 'gps_room' not in {r['name'] for r in c.execute(f'PRAGMA table_info({table})')}:
    c.execute(f"ALTER TABLE {table} ADD COLUMN gps_room TEXT NOT NULL DEFAULT ''")
  c.execute("INSERT OR IGNORE INTO driver_reviews(uid) SELECT id FROM users WHERE role='driver'")
  c.execute("UPDATE users SET online=0 WHERE role='driver' AND id NOT IN (SELECT uid FROM driver_reviews WHERE status='approved' AND expires>?)",(time.time(),))
CHECKS={'identity':'Cédula de identidad','selfie':'Selfie y prueba de vida','phone':'Teléfono +58','email':'Correo electrónico','license':'Licencia de conducir','medical':'Certificado médico vial','title':'Título o certificado del vehículo','circulation':'Carnet de circulación','insurance':'Seguro RCV','background':'Antecedentes penales','vehicle':'Inspección del carro o moto'}
EXPIRING=('license','medical','insurance')
ONBOARD_DOCS=tuple(k for k in CHECKS if k!='selfie')
def qualified(c,uid):
 return False  # Closed until an authorized production verification integration is implemented.
def review_info(c,uid):
 row=c.execute('SELECT * FROM driver_reviews WHERE uid=?',(uid,)).fetchone()
 if not row: return {'status':'pending','submitted':False,'checks':{},'eligible':False}
 status='expired' if row['status']=='approved' and row['expires']<=time.time() else row['status']
 return {'status':status,'submitted':bool(row['submitted']),'checks':json.loads(row['checks']),'eligible':qualified(c,uid),'expires':row['expires']}
def event(c,i,e): c.execute('INSERT INTO events(order_id,event,ts) VALUES(?,?,?)',(i,e,time.time()))
def dist(a,b):
 la,lo=POINTS[a]; lb,ob=POINTS[b]; return math.hypot((la-lb)*111,(lo-ob)*109)
def km(a,b):
 la,lo=map(math.radians,a); lb,ob=map(math.radians,b)
 h=math.sin((lb-la)/2)**2+math.cos(la)*math.cos(lb)*math.sin((ob-lo)/2)**2
 return 6371*2*math.asin(math.sqrt(min(1,max(0,h))))
def tick(c):
 now=time.time()
 c.execute("UPDATE users SET online=0 WHERE role='driver' AND id NOT IN (SELECT uid FROM driver_reviews WHERE status='approved' AND expires>?)",(now,))
 c.execute("DELETE FROM driver_gps WHERE uid IN (SELECT id FROM users WHERE online=0) AND uid NOT IN (SELECT driver FROM orders WHERE status IN ('accepted','arrived','in_progress') AND driver IS NOT NULL)")
 c.execute('DELETE FROM driver_gps WHERE seen<?',(now-GPS_TTL,))
 c.execute("DELETE FROM order_gps WHERE oid IN (SELECT id FROM orders WHERE status IN ('completed','cancelled'))")
 # Expire old GPS orders if never accepted. Do not cancel active rides automatically.
 c.execute("UPDATE orders SET status='cancelled',driver=NULL,deadline=NULL,updated=? WHERE gps_mode=1 AND status IN ('pending','offered') AND created<?",(now,now-1800))
 c.execute("DELETE FROM order_gps WHERE oid IN (SELECT id FROM orders WHERE status='cancelled' OR (gps_mode=1 AND created<?))",(now-14400,))
 for o in c.execute("SELECT * FROM orders WHERE status='offered' AND (deadline<=? OR driver IN (SELECT id FROM users WHERE online=0 OR last_seen<?) OR (gps_mode=1 AND driver NOT IN (SELECT uid FROM driver_gps)))",(now,now-60)).fetchall():
  c.execute("UPDATE attempts SET result='expired' WHERE order_id=? AND driver=?",(o['id'],o['driver']))
  c.execute("UPDATE orders SET status='pending',driver=NULL,deadline=NULL,updated=? WHERE id=?",(now,o['id'])); event(c,o['id'],'offer_expired')
 for o in c.execute("SELECT * FROM orders WHERE status='pending' ORDER BY created,id").fetchall():
  eligible=c.execute("""SELECT u.* FROM users u WHERE role='driver' AND online=1 AND EXISTS(SELECT 1 FROM driver_reviews v WHERE v.uid=u.id AND v.status='approved' AND v.expires>?) AND last_seen>=? AND (vehicle=? OR ?='any') AND u.gps_mode=? AND (u.gps_mode=0 OR u.gps_room=?) AND NOT EXISTS(SELECT 1 FROM orders x WHERE x.driver=u.id AND x.status IN ('offered','accepted','arrived','in_progress')) AND NOT EXISTS(SELECT 1 FROM attempts a WHERE a.order_id=? AND a.driver=u.id)""",(now,now-60,SERVICES[o['service']],SERVICES[o['service']],o['gps_mode'],o['gps_room'],o['id'])).fetchall()
  if not eligible: continue
  if o['gps_mode']:
   g=c.execute('SELECT * FROM order_gps WHERE oid=?',(o['id'],)).fetchone()
   if not g: continue
   candidates=[]
   for u in eligible:
    fix=c.execute('SELECT * FROM driver_gps WHERE uid=? AND seen>=?',(u['id'],now-GPS_TTL)).fetchone()
    if fix:
     distance=km((fix['lat'],fix['lon']),(g['plat'],g['plon']))
     if distance<=GPS_RADIUS_KM: candidates.append((distance,u['id'],u))
   if not candidates: continue
   d=min(candidates,key=lambda x:(x[0],x[1]))[2]
  else: d=min(eligible,key=lambda u:(dist(u['zone'],o['pickup']),u['id']))
  c.execute("INSERT INTO attempts VALUES(?,?,'offered')",(o['id'],d['id']))
  c.execute("UPDATE orders SET status='offered',driver=?,deadline=?,updated=? WHERE id=?",(d['id'],now+TTL,now,o['id'])); event(c,o['id'],'offered')
def worker(stop):
 while not stop.wait(2):
  try:
   with tx() as c: tick(c)
  except Exception: import traceback; traceback.print_exc()
@asynccontextmanager
async def lifespan(app):
 init(); foundation_init(); stop=threading.Event(); t=threading.Thread(target=worker,args=(stop,),daemon=True); t.start()
 yield
 stop.set(); t.join(timeout=3)
app=FastAPI(title='UBERVZLA MVP',lifespan=lifespan,docs_url=None,redoc_url=None)

def hashpw(p,s=None):
 s=s or secrets.token_hex(16); return s+':'+hashlib.pbkdf2_hmac('sha256',p.encode(),bytes.fromhex(s),210000).hex()
ROLES=('customer','driver','merchant')
def portal(r):
 role=r.headers.get('X-Portal','')
 if role not in ROLES: raise HTTPException(400,'Acceso de plataforma inválido')
 return role
def cookie_name(r): return 'ubervzla_'+portal(r)
def user(c,r):
 token=r.cookies.get(cookie_name(r),''); u=c.execute('SELECT u.* FROM users u JOIN sessions s ON s.uid=u.id WHERE s.token=? AND s.expiry>?',(hashlib.sha256(token.encode()).hexdigest(),time.time())).fetchone()
 if not u or u['role']!=portal(r): raise HTTPException(401,'Inicia sesión')
 if u['role']=='driver' and qualified(c,u['id']) and not c.execute('SELECT 1 FROM demo_face_sessions WHERE token=?',(hashlib.sha256(token.encode()).hexdigest(),)).fetchone(): raise HTTPException(401,'Reingresa y completa el paso facial demo')
 return u
def public(u): return {k:u[k] for k in ('id','name','login','role','vehicle','zone','online','gps_mode')}
def session(c,u,face=True):
 token=secrets.token_urlsafe(32); c.execute('DELETE FROM sessions WHERE expiry<?',(time.time(),)); c.execute('INSERT INTO sessions VALUES(?,?,?)',(hashlib.sha256(token.encode()).hexdigest(),u['id'],time.time()+86400))
 if u['role']=='driver' and face: c.execute('INSERT INTO demo_face_sessions VALUES(?)',(hashlib.sha256(token.encode()).hexdigest(),))
 res=JSONResponse(public(u)); res.set_cookie('ubervzla_'+u['role'],token,max_age=86400,httponly=True,samesite='strict',secure=True); return res
class Register(BaseModel):
 invite:str=Field(default='',max_length=100); name:str=Field(min_length=2,max_length=40); login:str=Field(min_length=3,max_length=32,pattern=r'^[a-zA-Z0-9_-]+$'); password:str=Field(min_length=12,max_length=100); role:str; vehicle:str=''; zone:str='El Viñedo'; category:str=''
class Login(BaseModel):
 login:str=Field(max_length=32); password:str=Field(max_length=100)
class Availability(BaseModel):
 online:bool; zone:str; gps_mode:bool=False; room:str=Field(default="",max_length=64)
class Fix(BaseModel):
 lat:float=Field(ge=-90,le=90,allow_inf_nan=False); lon:float=Field(ge=-180,le=180,allow_inf_nan=False); accuracy:float=Field(ge=0,le=1000,allow_inf_nan=False)
class Order(BaseModel):
 service:str; pickup:str; destination:str; pickup_gps:Fix|None=None; destination_gps:Fix|None=None; room:str=Field(default="",max_length=64)
class Action(BaseModel):
 action:str
@app.get('/')
def home():
 return HTMLResponse('<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>UBERVZLA | Venezuela en movimiento</title><style>*{box-sizing:border-box}body{margin:0;font:15px system-ui,sans-serif;color:#111827;background:#f6f7fb}header{display:flex;align-items:center;justify-content:space-between;gap:14px;max-width:1200px;margin:auto;padding:19px 24px}header strong{font-size:26px;font-style:italic;letter-spacing:-1.1px;white-space:nowrap}.mark{display:inline-block;width:30px;height:24px;background:linear-gradient(0deg,#ef343e 0 30%,#275aff 30% 60%,#ffdb32 60%);clip-path:polygon(0 30%,90% 0,100% 32%,61% 46%,95% 46%,85% 73%,40% 83%,67% 83%,55% 100%,0 75%,48% 59%,3% 61%,49% 44%);vertical-align:middle;margin-right:5px}nav{display:flex;gap:24px}a{color:inherit;text-decoration:none}nav a{font-size:14px;font-weight:650}.cta{display:inline-flex;align-items:center;justify-content:center;background:#5236e9;color:white;border-radius:10px;padding:12px 19px;font-weight:750}.cta.secondary{border:1px solid #c5c9d5;color:#241d57;background:white}main{max-width:1200px;margin:auto;padding:0 24px}.hero{position:relative;overflow:hidden;background:#101827;color:white;border-radius:22px;display:grid;grid-template-columns:1.03fr .97fr;align-items:center;min-height:410px}.copy{padding:42px;position:relative;z-index:1}.eyebrow{color:#c3b8ff;font-size:11px;font-weight:800;letter-spacing:1.6px;text-transform:uppercase}.hero h1{font-size:clamp(34px,4.9vw,60px);letter-spacing:-2.2px;line-height:1.04;margin:16px 0}.hero p{font-size:16px;line-height:1.55;color:#d8dfed;max-width:420px}.hero .cta{margin-top:12px}.heroart{width:100%;height:100%;min-height:260px;object-fit:cover}.services{display:flex;gap:18px;margin-top:28px;font-weight:700;color:#dbe2f1;font-size:12px}.services span{display:grid;gap:6px}.services svg{width:28px;height:28px}.sectionhead{display:flex;justify-content:space-between;align-items:end;margin:28px 0 12px}.sectionhead h2{margin:0;font-size:24px;letter-spacing:-.7px}.sectionhead small{color:#647084}.cards{display:grid;grid-template-columns:repeat(3,1fr);gap:14px}.card{padding:21px;background:white;border:1px solid #e5e8ee;border-radius:17px;box-shadow:0 5px 15px #15213b08}.card .icon{display:grid;place-items:center;width:48px;height:48px;border-radius:13px;background:#f0edff;color:#4930e8}.card .icon svg{width:28px;height:28px}.card:nth-child(2) .icon{background:#e0fae8;color:#078b36}.card:nth-child(3) .icon{background:#fff1db;color:#94600a}.card h3{font-size:21px;letter-spacing:-.4px;margin:12px 0 7px}.card p{color:#647084;line-height:1.5;min-height:45px}.links{display:flex;align-items:center;gap:10px;flex-wrap:wrap}.links a{font-size:13px;font-weight:750;color:#4930e8}.links .cta{color:white}.demo{border:1px solid #e3ddfa;background:#f0edff;color:#51487e;border-radius:12px;padding:12px;font-size:12px;margin:20px 0}footer{padding:14px 20px 24px;text-align:center;font-size:12px;color:#647084}@media(max-width:760px){header{padding:15px 13px}header strong{font-size:21px}header nav{display:none}header .cta{font-size:12px;padding:10px 12px}main{padding:0 11px}.hero{grid-template-columns:1fr;min-height:0;border-radius:18px}.copy{padding:24px 20px 10px}.hero h1{font-size:36px;letter-spacing:-1.5px}.hero p{font-size:14px}.heroart{max-height:245px;min-height:0}.services{margin-top:17px}.cards{grid-template-columns:1fr;gap:10px}.sectionhead{margin:20px 0 10px}.sectionhead h2{font-size:21px}.sectionhead small{display:none}.card{padding:16px}.card p{min-height:0}.card h3{font-size:19px}} </style></head><body><header><strong><i class="mark"></i>UBERVZLA</strong><nav><a href="#accesos">Servicios</a><a href="/driver">Conductores</a><a href="/comercio">Comercios</a></nav><a class="cta" href="#accesos">Iniciar sesión</a></header><main><section class="hero"><div class="copy"><span class="eyebrow">Venezuela en movimiento</span><h1>Transporte, compras y entregas en Venezuela.</h1><p>Una sola plataforma para moverte, comprar y recibir lo que necesitas.</p><a class="cta" href="/cliente?registro=1">Comenzar ahora →</a><div class="services"><span>◉ Viajes</span><span>▣ Compras</span><span>◇ Entregas</span></div></div><svg class="heroart" viewBox="0 0 500 370" role="img" aria-label="Ilustración de ciudad venezolana y vehículo de movilidad"><defs><linearGradient id="sky" x1="0" y1="0" x2="0" y2="1"><stop stop-color="#395587"/><stop offset="1" stop-color="#a8bddb"/></linearGradient><linearGradient id="car" x1="0" y1="0" x2="0" y2="1"><stop stop-color="#fff"/><stop offset="1" stop-color="#aeb9c7"/></linearGradient></defs><rect width="500" height="370" fill="url(#sky)"/><circle cx="415" cy="72" r="34" fill="#f4df9c" opacity=".85"/><path d="M0 158 68 98 125 150 206 46 270 105 308 68 415 155 500 114V285H0Z" fill="#476a6e"/><path d="M0 200 80 137 160 185 218 126 297 190 385 121 500 200V290H0Z" fill="#315453"/><g fill="#c6b5a6"><path d="M22 191h39v98H22zM80 161h47v128H80zM152 205h44v84h-44zM210 178h42v111h-42zM280 150h52v139h-52zM357 193h46v96h-46zM430 174h48v115h-48z"/></g><g fill="#5e7283" opacity=".8"><rect x="28" y="199" width="7" height="10" rx="1"/><rect x="28" y="217" width="7" height="10" rx="1"/><rect x="28" y="235" width="7" height="10" rx="1"/><rect x="28" y="253" width="7" height="10" rx="1"/><rect x="28" y="271" width="7" height="10" rx="1"/><rect x="40" y="199" width="7" height="10" rx="1"/><rect x="40" y="217" width="7" height="10" rx="1"/><rect x="40" y="235" width="7" height="10" rx="1"/><rect x="40" y="253" width="7" height="10" rx="1"/><rect x="40" y="271" width="7" height="10" rx="1"/><rect x="52" y="199" width="7" height="10" rx="1"/><rect x="52" y="217" width="7" height="10" rx="1"/><rect x="52" y="235" width="7" height="10" rx="1"/><rect x="52" y="253" width="7" height="10" rx="1"/><rect x="52" y="271" width="7" height="10" rx="1"/><rect x="86" y="172" width="7" height="10" rx="1"/><rect x="86" y="190" width="7" height="10" rx="1"/><rect x="86" y="208" width="7" height="10" rx="1"/><rect x="86" y="226" width="7" height="10" rx="1"/><rect x="86" y="244" width="7" height="10" rx="1"/><rect x="86" y="262" width="7" height="10" rx="1"/><rect x="86" y="280" width="7" height="10" rx="1"/><rect x="98" y="172" width="7" height="10" rx="1"/><rect x="98" y="190" width="7" height="10" rx="1"/><rect x="98" y="208" width="7" height="10" rx="1"/><rect x="98" y="226" width="7" height="10" rx="1"/><rect x="98" y="244" width="7" height="10" rx="1"/><rect x="98" y="262" width="7" height="10" rx="1"/><rect x="98" y="280" width="7" height="10" rx="1"/><rect x="110" y="172" width="7" height="10" rx="1"/><rect x="110" y="190" width="7" height="10" rx="1"/><rect x="110" y="208" width="7" height="10" rx="1"/><rect x="110" y="226" width="7" height="10" rx="1"/><rect x="110" y="244" width="7" height="10" rx="1"/><rect x="110" y="262" width="7" height="10" rx="1"/><rect x="110" y="280" width="7" height="10" rx="1"/><rect x="158" y="214" width="7" height="10" rx="1"/><rect x="158" y="232" width="7" height="10" rx="1"/><rect x="158" y="250" width="7" height="10" rx="1"/><rect x="158" y="268" width="7" height="10" rx="1"/><rect x="170" y="214" width="7" height="10" rx="1"/><rect x="170" y="232" width="7" height="10" rx="1"/><rect x="170" y="250" width="7" height="10" rx="1"/><rect x="170" y="268" width="7" height="10" rx="1"/><rect x="182" y="214" width="7" height="10" rx="1"/><rect x="182" y="232" width="7" height="10" rx="1"/><rect x="182" y="250" width="7" height="10" rx="1"/><rect x="182" y="268" width="7" height="10" rx="1"/><rect x="216" y="187" width="7" height="10" rx="1"/><rect x="216" y="205" width="7" height="10" rx="1"/><rect x="216" y="223" width="7" height="10" rx="1"/><rect x="216" y="241" width="7" height="10" rx="1"/><rect x="216" y="259" width="7" height="10" rx="1"/><rect x="216" y="277" width="7" height="10" rx="1"/><rect x="228" y="187" width="7" height="10" rx="1"/><rect x="228" y="205" width="7" height="10" rx="1"/><rect x="228" y="223" width="7" height="10" rx="1"/><rect x="228" y="241" width="7" height="10" rx="1"/><rect x="228" y="259" width="7" height="10" rx="1"/><rect x="228" y="277" width="7" height="10" rx="1"/><rect x="240" y="187" width="7" height="10" rx="1"/><rect x="240" y="205" width="7" height="10" rx="1"/><rect x="240" y="223" width="7" height="10" rx="1"/><rect x="240" y="241" width="7" height="10" rx="1"/><rect x="240" y="259" width="7" height="10" rx="1"/><rect x="240" y="277" width="7" height="10" rx="1"/><rect x="286" y="162" width="7" height="10" rx="1"/><rect x="286" y="180" width="7" height="10" rx="1"/><rect x="286" y="198" width="7" height="10" rx="1"/><rect x="286" y="216" width="7" height="10" rx="1"/><rect x="286" y="234" width="7" height="10" rx="1"/><rect x="286" y="252" width="7" height="10" rx="1"/><rect x="286" y="270" width="7" height="10" rx="1"/><rect x="298" y="162" width="7" height="10" rx="1"/><rect x="298" y="180" width="7" height="10" rx="1"/><rect x="298" y="198" width="7" height="10" rx="1"/><rect x="298" y="216" width="7" height="10" rx="1"/><rect x="298" y="234" width="7" height="10" rx="1"/><rect x="298" y="252" width="7" height="10" rx="1"/><rect x="298" y="270" width="7" height="10" rx="1"/><rect x="310" y="162" width="7" height="10" rx="1"/><rect x="310" y="180" width="7" height="10" rx="1"/><rect x="310" y="198" width="7" height="10" rx="1"/><rect x="310" y="216" width="7" height="10" rx="1"/><rect x="310" y="234" width="7" height="10" rx="1"/><rect x="310" y="252" width="7" height="10" rx="1"/><rect x="310" y="270" width="7" height="10" rx="1"/><rect x="363" y="202" width="7" height="10" rx="1"/><rect x="363" y="220" width="7" height="10" rx="1"/><rect x="363" y="238" width="7" height="10" rx="1"/><rect x="363" y="256" width="7" height="10" rx="1"/><rect x="363" y="274" width="7" height="10" rx="1"/><rect x="375" y="202" width="7" height="10" rx="1"/><rect x="375" y="220" width="7" height="10" rx="1"/><rect x="375" y="238" width="7" height="10" rx="1"/><rect x="375" y="256" width="7" height="10" rx="1"/><rect x="375" y="274" width="7" height="10" rx="1"/><rect x="387" y="202" width="7" height="10" rx="1"/><rect x="387" y="220" width="7" height="10" rx="1"/><rect x="387" y="238" width="7" height="10" rx="1"/><rect x="387" y="256" width="7" height="10" rx="1"/><rect x="387" y="274" width="7" height="10" rx="1"/><rect x="436" y="185" width="7" height="10" rx="1"/><rect x="436" y="203" width="7" height="10" rx="1"/><rect x="436" y="221" width="7" height="10" rx="1"/><rect x="436" y="239" width="7" height="10" rx="1"/><rect x="436" y="257" width="7" height="10" rx="1"/><rect x="436" y="275" width="7" height="10" rx="1"/><rect x="448" y="185" width="7" height="10" rx="1"/><rect x="448" y="203" width="7" height="10" rx="1"/><rect x="448" y="221" width="7" height="10" rx="1"/><rect x="448" y="239" width="7" height="10" rx="1"/><rect x="448" y="257" width="7" height="10" rx="1"/><rect x="448" y="275" width="7" height="10" rx="1"/><rect x="460" y="185" width="7" height="10" rx="1"/><rect x="460" y="203" width="7" height="10" rx="1"/><rect x="460" y="221" width="7" height="10" rx="1"/><rect x="460" y="239" width="7" height="10" rx="1"/><rect x="460" y="257" width="7" height="10" rx="1"/><rect x="460" y="275" width="7" height="10" rx="1"/></g><path d="M0 287H500V370H0Z" fill="#343b49"/><path d="M0 346H500" stroke="#fff" stroke-width="3" stroke-dasharray="27 24" opacity=".6"/><ellipse cx="303" cy="337" rx="166" ry="17" fill="#111827" opacity=".4"/><g><path d="M127 293 169 280 208 236Q222 222 250 222h104q33 0 54 21l36 37 27 11q12 8 12 29v10H119v-21q0-11 8-16Z" fill="url(#car)" stroke="#8995a5" stroke-width="2"/><path d="M185 279 217 241q8-9 28-9h55v47Z M311 232h39q29 0 46 17l29 30H311Z" fill="#233347"/><path d="M122 307h359" stroke="#8995a5" stroke-width="2"/><path d="M151 325h288" stroke="#2e61f5" stroke-width="7"/><path d="M151 319h288" stroke="#ffd633" stroke-width="5"/><path d="M151 331h288" stroke="#ea3643" stroke-width="4"/><circle cx="188" cy="329" r="26" fill="#17202b"/><circle cx="188" cy="329" r="13" fill="#aab6c6"/><circle cx="423" cy="329" r="26" fill="#17202b"/><circle cx="423" cy="329" r="13" fill="#aab6c6"/><text x="267" y="302" font-size="16" font-weight="900" font-style="italic" font-family="system-ui" fill="#17243a">UBERVZLA</text></g></svg></section><div class="sectionhead" id="accesos"><h2>Elige tu plataforma</h2><small>Tres accesos independientes</small></div><section class="cards"><article class="card"><div class="icon"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="m5 11 2-6h10l2 6M3 11h18v7H3zM5 18v3m14-3v3M7 14h1m8 0h1"/></svg></div><h3>Soy cliente</h3><p>Pide viajes, compra en comercios y envía paquetes.</p><div class="links"><a class="cta" href="/cliente?registro=1">Registrarme</a><a href="/cliente">Entrar →</a></div></article><article class="card"><div class="icon"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M3 12h18M12 12v9m-6-9 6 5 6-5"/></svg></div><h3>Quiero conducir</h3><p>Registra tu carro o moto y recibe ofertas de trabajo.</p><div class="links"><a class="cta" href="/driver?registro=1">Registrarme</a><a href="/driver">Entrar →</a></div></article><article class="card"><div class="icon"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M3 9h18L19 3H5zM5 9v12h14V9M9 21v-7h6v7"/></svg></div><h3>Soy comerciante</h3><p>Publica productos y recibe pedidos de tus clientes.</p><div class="links"><a class="cta" href="/comercio?registro=1">Registrarme</a><a href="/comercio">Entrar →</a></div></article></section><div class="demo"><b>Inscripción de conductores.</b> Recepción de expedientes desactivada hasta completar seguridad y privacidad. Sin cobros ni viajes habilitados.</div></main><footer>UBERVZLA · Base de inscripción · Venezuela · <a href="/soporte">Soporte</a></footer></body></html>',headers={'Cache-Control':'no-store'})
@app.get('/cliente')
@app.get('/driver')
@app.get('/comercio')
def portal_page(r:Request):
 role={'/cliente':'customer','/driver':'driver','/comercio':'merchant'}[r.url.path]
 return HTMLResponse((BASE/'driver.html').read_text(encoding='utf-8').replace('<!-- INVITE_FIELD -->', '<label class="field">Código privado de invitación<input name="invite" required maxlength="100" autocomplete="off" placeholder="Código recibido"></label>' if invitation_required() else ''),headers={'Cache-Control':'no-store'}) if role=='driver' else HTMLResponse('<h1>UBERVZLA</h1><p>Este portal aún no está habilitado.</p><a href="/driver">Conductores</a>',status_code=503)
@app.get('/health')
def health():
 with connect() as c: c.execute('SELECT 1 FROM users LIMIT 1')
 return {'status':'ok','version':'0.8.6-open-registration','invitation_required':invitation_required(),'mode':'INTAKE_ONLY','dispatch_enabled':False,'payout_enabled':False}
def invitation_required():
 return os.getenv('UBERVZLA_INVITE_REQUIRED','0')=='1'

@app.post('/api/register')
def register(data:Register,r:Request):
 if data.role!=portal(r): raise HTTPException(403,'Registro no corresponde a esta plataforma')
 if data.role not in ('customer','driver','merchant') or data.zone not in POINTS or (data.role=='driver' and data.vehicle not in ('car','moto')): raise HTTPException(400,'Datos inválidos')
 if data.role=='merchant' and data.category not in ('Restaurante','Supermercado','Farmacia','Panadería','Tienda','Otro'): raise HTTPException(400,'Categoría inválida')
 with tx() as c:
  if invitation_required():
   digest=hashlib.sha256(data.invite.encode()).hexdigest()
   configured={v.strip().lower() for v in os.getenv('UBERVZLA_INVITE_HASHES','').split(',') if re.fullmatch(r'[a-fA-F0-9]{64}',v.strip())}
   if digest not in configured: raise HTTPException(403,'Invitación privada inválida')
   try: c.execute('INSERT INTO intake_invites_used(digest,used) VALUES(?,?)',(digest,time.time()))
   except sqlite3.IntegrityError: raise HTTPException(403,'Invitación ya utilizada')
  try: i=c.execute('INSERT INTO users(name,login,pw,role,vehicle,zone) VALUES(?,?,?,?,?,?)',(data.name.strip(),data.login.lower(),hashpw(data.password),data.role,data.vehicle if data.role=='driver' else '',data.zone)).lastrowid
  except sqlite3.IntegrityError: raise HTTPException(409,'Ese usuario ya existe')
  if data.role=='driver': c.execute('INSERT INTO driver_reviews(uid) VALUES(?)',(i,))
  if data.role=='merchant': c.execute('INSERT INTO shops VALUES(?,?)',(i,data.category))
  u=c.execute('SELECT * FROM users WHERE id=?',(i,)).fetchone()
  return session(c,u,face=False) if u['role']=='driver' else session(c,u)
@app.post('/api/login')
def login(data:Login,r:Request):
 with tx() as c:
  u=c.execute('SELECT * FROM users WHERE login=?',(data.login.lower(),)).fetchone()
  if not u or u['role']!=portal(r) or not hmac.compare_digest(u['pw'],hashpw(data.password,u['pw'].split(':')[0])): raise HTTPException(401,'Usuario o clave incorrectos')
  return session(c,u,face=False)  # Applicant access only, never authorization to drive.
@app.post('/api/logout')
def logout(r:Request):
 with tx() as c:
  u=user(c,r)
  if u['role']=='driver':
   c.execute('UPDATE users SET online=0 WHERE id=?',(u['id'],)); c.execute('DELETE FROM driver_gps WHERE uid=?',(u['id'],))
  c.execute('DELETE FROM sessions WHERE token=?',(hashlib.sha256(r.cookies.get(cookie_name(r),'').encode()).hexdigest(),)); tick(c)
 res=JSONResponse({'ok':True}); res.delete_cookie(cookie_name(r)); return res
@app.post('/api/availability')
def availability(data:Availability,r:Request):
 if data.zone not in POINTS: raise HTTPException(400,'Zona inválida')
 with tx() as c:
  u=user(c,r)
  if u['role']!='driver': raise HTTPException(403,'Solo conductores')
  if data.online and not qualified(c,u['id']): raise HTTPException(403,'Cuenta no aprobada o documentos vencidos (demo)')
  if data.gps_mode and data.online and len(data.room.strip())<8: raise HTTPException(400,'Código de prueba: mínimo 8 caracteres')
  room=hashlib.sha256(data.room.strip().encode()).hexdigest() if data.gps_mode and data.room.strip() else u['gps_room'] if data.gps_mode else ''
  if (bool(u['gps_mode'])!=data.gps_mode or u['gps_room']!=room) and c.execute("SELECT 1 FROM orders WHERE driver=? AND status IN ('offered','accepted','arrived','in_progress')",(u['id'],)).fetchone(): raise HTTPException(409,'Finaliza o rechaza la orden antes de cambiar modo')
  c.execute('UPDATE users SET online=?,zone=?,last_seen=?,gps_mode=?,gps_room=? WHERE id=?',(int(data.online),data.zone,time.time(),int(data.gps_mode),room,u['id']))
  if not data.online or not data.gps_mode: c.execute('DELETE FROM driver_gps WHERE uid=?',(u['id'],))
  tick(c)
  return {'ok':True}
@app.post('/api/gps')
def gps(data:Fix,r:Request):
 with tx() as c:
  u=user(c,r)
  if u['role']!='driver' or not u['online'] or not u['gps_mode']: raise HTTPException(403,'Activa el modo GPS y conéctate primero')
  c.execute('INSERT INTO driver_gps VALUES(?,?,?,?,?) ON CONFLICT(uid) DO UPDATE SET lat=excluded.lat,lon=excluded.lon,accuracy=excluded.accuracy,seen=excluded.seen',(u['id'],data.lat,data.lon,data.accuracy,time.time()))
  c.execute('UPDATE users SET last_seen=? WHERE id=?',(time.time(),u['id'])); tick(c)
  return {'ok':True}
@app.post('/api/gps/stop')
def gps_stop(r:Request):
 with tx() as c:
  u=user(c,r)
  if u['role']!='driver': raise HTTPException(403,'Solo conductores')
  c.execute('DELETE FROM driver_gps WHERE uid=?',(u['id'],)); c.execute('UPDATE users SET online=0 WHERE id=?',(u['id'],)); tick(c)
  return {'ok':True}
@app.post('/api/orders')
def new_order(data:Order,r:Request):
 real=bool(data.pickup_gps and data.destination_gps)
 if data.service not in SERVICES or (bool(data.pickup_gps)!=bool(data.destination_gps)) or (not real and (data.pickup not in POINTS or data.destination not in POINTS or data.pickup==data.destination)): raise HTTPException(400,'Selecciona servicio y dos puntos distintos')
 if real:
  if len(data.room.strip())<8: raise HTTPException(400,'Código de prueba: mínimo 8 caracteres')
  distance=km((data.pickup_gps.lat,data.pickup_gps.lon),(data.destination_gps.lat,data.destination_gps.lon))
  if not .02<=distance<=100: raise HTTPException(400,'Distancia de prueba permitida: 20 m a 100 km')
 else: distance=dist(data.pickup,data.destination)
 with tx() as c:
  u=user(c,r)
  if u['role']!='customer': raise HTTPException(403,'Solo clientes')
  if c.execute("SELECT 1 FROM orders WHERE customer=? AND status NOT IN ('completed','cancelled')",(u['id'],)).fetchone(): raise HTTPException(409,'Ya tienes una solicitud activa')
  now=time.time(); price=round(PRICES[data.service]+distance*.4,2)
  i=c.execute("INSERT INTO orders(customer,service,pickup,destination,price,status,created,updated,gps_mode,gps_room) VALUES(?,?,?,?,?,'pending',?,?,?,?)",(u['id'],data.service,'Punto GPS de recogida' if real else data.pickup,'Destino GPS' if real else data.destination,price,now,now,int(real),hashlib.sha256(data.room.strip().encode()).hexdigest() if real else "")).lastrowid
  if real: c.execute('INSERT INTO order_gps VALUES(?,?,?,?,?)',(i,data.pickup_gps.lat,data.pickup_gps.lon,data.destination_gps.lat,data.destination_gps.lon))
  event(c,i,'created'); tick(c); return {'id':i,'price':price}
@app.post('/api/orders/{oid}/action')
def action(oid:int,data:Action,r:Request):
 with tx() as c:
  u=user(c,r); tick(c); o=c.execute('SELECT * FROM orders WHERE id=?',(oid,)).fetchone()
  if not o: raise HTTPException(404,'Orden no encontrada')
  a=data.action; now=time.time(); state=o['status']
  if a=='cancel' and u['role']=='customer' and o['customer']==u['id'] and state in ('preparing','pending','offered','accepted','arrived'):
   c.execute("UPDATE orders SET status='cancelled',deadline=NULL,updated=? WHERE id=?",(now,oid)); event(c,oid,'cancelled')
  elif u['role']=='merchant' and a=='ready' and state=='preparing' and c.execute('SELECT 1 FROM shop_orders WHERE order_id=? AND merchant=?',(oid,u['id'])).fetchone():
   c.execute("UPDATE orders SET status='pending',updated=? WHERE id=?",(now,oid)); event(c,oid,'merchant_ready')
  elif u['role']=='driver' and o['driver']==u['id']:
   if a=='accept' and not qualified(c,u['id']): raise HTTPException(403,'Cuenta no autorizada')
   if a in ('accept','reject') and state=='offered' and o['deadline']>now:
    c.execute('UPDATE attempts SET result=? WHERE order_id=? AND driver=?',(a,oid,u['id']))
    if a=='accept': c.execute("UPDATE orders SET status='accepted',deadline=NULL,updated=? WHERE id=?",(now,oid))
    else: c.execute("UPDATE orders SET status='pending',driver=NULL,deadline=NULL,updated=? WHERE id=?",(now,oid))
    event(c,oid,a)
   elif (state,a) in {('accepted','arrive'),('arrived','start'),('in_progress','complete')}:
    nextstate={'arrive':'arrived','start':'in_progress','complete':'completed'}[a]
    c.execute('UPDATE orders SET status=?,updated=? WHERE id=?',(nextstate,now,oid)); event(c,oid,nextstate)
    if a=='complete' and not o['gps_mode']: c.execute('UPDATE users SET zone=? WHERE id=?',(o['destination'],u['id']))
   else: raise HTTPException(409,'Oferta vencida o acción inválida')
  else: raise HTTPException(403,'Orden no asignada a tu cuenta o acción no permitida')
  tick(c); return {'ok':True}
@app.get('/api/state')
def state(r:Request):
 with tx() as c:
  u=user(c,r)
  if u['role']=='driver': c.execute('UPDATE users SET last_seen=? WHERE id=?',(time.time(),u['id']))
  tick(c)
  query="SELECT o.*, d.name driver_name, d.zone driver_zone, so.product_name, so.product_cents FROM orders o LEFT JOIN users d ON d.id=o.driver LEFT JOIN shop_orders so ON so.order_id=o.id WHERE "
  query+= 'o.customer=?' if u['role']=='customer' else ('o.driver=?' if u['role']=='driver' else 'so.merchant=?')
  rows=c.execute(query+' ORDER BY o.id DESC LIMIT 30',(u['id'],)).fetchall()
  orders=[]
  for row in rows:
   o=dict(row); o.pop('gps_room',None); o['driver_pay']=round(o['price']*.85,2)
   if u['role']=='customer' and o['status']=='offered': o['driver_name']=None; o['driver_zone']=None; o['driver']=None
   if o['gps_mode'] and o['status'] not in ('completed','cancelled') and u['role'] in ('customer','driver'):
    g=c.execute('SELECT * FROM order_gps WHERE oid=?',(o['id'],)).fetchone()
    if g and (u['role']=='customer' or o['status'] in ACTIVE): o['gps_points']={'pickup':[g['plat'],g['plon']],'destination':[g['dlat'],g['dlon']]}
    if g and u['role']=='driver' and o['status']=='offered':
     fix=c.execute('SELECT * FROM driver_gps WHERE uid=?',(u['id'],)).fetchone()
     if fix: o['pickup_distance_km']=round(km((fix['lat'],fix['lon']),(g['plat'],g['plon'])),1)
     o['trip_distance_km']=round(km((g['plat'],g['plon']),(g['dlat'],g['dlon'])),1)
    if o['status'] in ACTIVE:
     fix=c.execute('SELECT lat,lon,accuracy,seen FROM driver_gps WHERE uid=? AND seen>=?',(o['driver'],time.time()-GPS_TTL)).fetchone()
     if fix: o['driver_gps']=dict(fix)
   orders.append(o)
  products=[dict(p) for p in c.execute('SELECT id,name,price_cents FROM products WHERE merchant=?',(u['id'],))] if u['role']=='merchant' else []
  return JSONResponse({'products':products,'me':public(c.execute('SELECT * FROM users WHERE id=?',(u['id'],)).fetchone()),'review':review_info(c,u['id']) if u['role']=='driver' else None,'wallet_demo_cents':wallet(c,u['id']) if u['role']=='driver' else 0,'orders':orders,'points':POINTS,'now':time.time(),'demo':True},headers={'Cache-Control':'no-store'})

class Product(BaseModel):
 name:str=Field(min_length=2,max_length=80); price_cents:int=Field(ge=1,le=1000000)
class Purchase(BaseModel):
 product_id:int; destination:str
@app.post('/api/products')
def add_product(data:Product,r:Request):
 with tx() as c:
  u=user(c,r)
  if u['role']!='merchant': raise HTTPException(403,'Solo comercios')
  i=c.execute('INSERT INTO products(merchant,name,price_cents) VALUES(?,?,?)',(u['id'],data.name.strip(),data.price_cents)).lastrowid
  return {'id':i}
@app.get('/api/catalog')
def catalog(r:Request):
 with tx() as c:
  u=user(c,r)
  if u['role']!='customer': raise HTTPException(403,'Solo clientes')
  return [dict(p) for p in c.execute('SELECT p.id,p.name,p.price_cents,u.name shop,u.zone,s.category FROM products p JOIN shops s ON s.uid=p.merchant JOIN users u ON u.id=s.uid ORDER BY p.id DESC LIMIT 100')]
@app.post('/api/purchase')
def purchase(data:Purchase,r:Request):
 if data.destination not in POINTS: raise HTTPException(400,'Zona inválida')
 with tx() as c:
  u=user(c,r)
  if u['role']!='customer': raise HTTPException(403,'Solo clientes')
  if c.execute("SELECT 1 FROM orders WHERE customer=? AND status NOT IN ('completed','cancelled')",(u['id'],)).fetchone(): raise HTTPException(409,'Ya tienes una solicitud activa')
  p=c.execute('SELECT p.*,u.zone FROM products p JOIN users u ON u.id=p.merchant WHERE p.id=?',(data.product_id,)).fetchone()
  if not p: raise HTTPException(404,'Producto no disponible')
  now=time.time(); price=round(PRICES['delivery']+dist(p['zone'],data.destination)*.4,2)
  i=c.execute("INSERT INTO orders(customer,service,pickup,destination,price,status,created,updated) VALUES(?,?,?,?,?,'preparing',?,?)",(u['id'],'delivery',p['zone'],data.destination,price,now,now)).lastrowid
  c.execute('INSERT INTO shop_orders VALUES(?,?,?,?)',(i,p['merchant'],p['name'],p['price_cents'])); event(c,i,'purchase_created'); return {'id':i,'price':price,'total':round(price+p['price_cents']/100,2)}


# DEMO ONLY: no personal documents, biometric processing or real checks.
class ReviewDecision(BaseModel):
 decision:str
 checks:dict[str,bool]=Field(default_factory=dict)
 dates:dict[str,str]=Field(default_factory=dict)

def admin_auth(r):
 key=os.getenv('UBERVZLA_ADMIN_KEY','')
 if len(key)<32: raise HTTPException(503,'Panel sin configurar. Define UBERVZLA_ADMIN_KEY de al menos 32 caracteres.')
 supplied=r.headers.get('Authorization','')
 if not hmac.compare_digest(supplied.encode(),('Bearer '+key).encode()): raise HTTPException(401,'Acceso administrativo inválido')
@app.get('/admin')
def admin_page():
 return HTMLResponse((BASE/'admin.html').read_text(encoding='utf-8'),headers={'Cache-Control':'no-store'})
class DemoDocuments(BaseModel):
 documents:list[str]=Field(default_factory=list,max_length=20)
@app.post('/api/review/submit')
def submit_review(data:DemoDocuments,r:Request):
 with tx() as c:
  u=user(c,r)
  if u['role']!='driver': raise HTTPException(403,'Solo conductor')
  current=review_info(c,u['id'])
  if current['status'] not in ('pending','correction','expired','rejected') or (current['status']=='pending' and current['submitted']): raise HTTPException(409,'No puedes reenviar esta solicitud')
  if set(data.documents)!=set(ONBOARD_DOCS): raise HTTPException(400,'Completa todos los documentos ficticios y controles antes de la selfie')
  binding=hashlib.sha256(r.cookies.get(cookie_name(r),'').encode()).hexdigest()
  return face_challenge(c,u,'onboarding',binding)
@app.get('/api/admin/drivers')
def admin_drivers(r:Request):
 admin_auth(r)
 with tx() as c:
  return JSONResponse({'checks':CHECKS,'expiring':EXPIRING,'drivers':[{'id':u['id'],'name':u['name'],'login':u['login'],'vehicle':u['vehicle'],**review_info(c,u['id'])} for u in c.execute("SELECT * FROM users WHERE role='driver' ORDER BY id DESC")]},headers={'Cache-Control':'no-store'})
@app.post('/api/admin/drivers/{uid}')
def decide_review(uid:int,data:ReviewDecision,r:Request):
 admin_auth(r)
 if data.decision not in ('approved','correction','rejected','suspended'): raise HTTPException(400,'Decisión inválida')
 with tx() as c:
  row=c.execute('SELECT * FROM driver_reviews WHERE uid=?',(uid,)).fetchone()
  if not row: raise HTTPException(404,'Conductor no encontrado')
  expires=0
  checks={k:bool(data.checks.get(k,False)) for k in CHECKS}
  if data.decision=='approved':
   if not row['submitted'] or not all(checks.values()): raise HTTPException(400,'Solicitud y todos los controles demo son obligatorios')
   try: stamps=[datetime.fromisoformat(data.dates[k]).replace(tzinfo=timezone.utc).timestamp()+86400 for k in EXPIRING]
   except (ValueError,KeyError,OverflowError): raise HTTPException(400,'Indica las tres fechas de vigencia ficticias')
   expires=min(stamps)
   if expires<=time.time(): raise HTTPException(400,'Hay documentos de prueba vencidos')
  payload=json.dumps(checks)
  c.execute('UPDATE driver_reviews SET status=?,checks=?,expires=?,updated=? WHERE uid=?',(data.decision,payload,expires,time.time(),uid))
  c.execute('INSERT INTO review_audit(uid,decision,checks,ts) VALUES(?,?,?,?)',(uid,data.decision,json.dumps({'checks':checks,'dates':{k:data.dates.get(k) for k in EXPIRING}}),time.time()))
  tick(c)
  return review_info(c,uid)


# The following is a UX/state-machine simulation. No camera, biometric comparison,
# live payout or official identity verification is enabled by this code.
def wallet(c,uid):
 earned=sum(round(round(r['price']*.85,2)*100) for r in c.execute("SELECT price FROM orders WHERE driver=? AND status='completed'",(uid,)))
 paid=c.execute('SELECT COALESCE(SUM(cents),0) FROM demo_withdrawals WHERE uid=?',(uid,)).fetchone()[0]
 return max(0,earned-paid)
def face_challenge(c,u,purpose,binding='',cents=0):
 c.execute('DELETE FROM demo_face_challenges WHERE expiry<=?',(time.time(),))
 c.execute('DELETE FROM demo_face_challenges WHERE uid=? AND purpose=?',(u['id'],purpose))
 token=secrets.token_urlsafe(32)
 c.execute('INSERT INTO demo_face_challenges VALUES(?,?,?,?,?,?)',(hashlib.sha256(token.encode()).hexdigest(),u['id'],purpose,time.time()+120,binding,cents))
 return {'face_demo_required':True,'challenge':token,'purpose':purpose,'expires_in':120,'demo_only':True}
class FaceDemo(BaseModel):
 challenge:str=Field(min_length=20,max_length=128)
 confirm_demo:bool
class DemoWithdraw(BaseModel):
 cents:int=Field(gt=0,le=10000000)
@app.post('/api/face-demo/confirm')
def face_confirm(data:FaceDemo,r:Request):
 if portal(r)!='driver' or not data.confirm_demo: raise HTTPException(400,'Confirmación demo requerida')
 with tx() as c:
  h=hashlib.sha256(data.challenge.encode()).hexdigest()
  row=c.execute('SELECT * FROM demo_face_challenges WHERE token=? AND expiry>?',(h,time.time())).fetchone()
  if not row: raise HTTPException(400,'Prueba facial vencida o usada; vuelve a empezar')
  u=c.execute('SELECT * FROM users WHERE id=?',(row['uid'],)).fetchone()
  if row['purpose']=='login':
   c.execute('DELETE FROM demo_face_challenges WHERE token=?',(h,))
   return session(c,u)
  current=user(c,r)
  binding=hashlib.sha256(r.cookies.get(cookie_name(r),'').encode()).hexdigest()
  if current['id']!=u['id'] or row['binding']!=binding: raise HTTPException(403,'Prueba no corresponde a esta sesión')
  if row['purpose']=='onboarding':
   v=review_info(c,u['id'])
   if v['status'] not in ('pending','correction','expired','rejected') or (v['status']=='pending' and v['submitted']): raise HTTPException(409,'La solicitud ya no se puede enviar')
   c.execute('DELETE FROM demo_face_challenges WHERE token=?',(h,))
   c.execute("UPDATE driver_reviews SET submitted=1,status='pending',checks='{}',expires=0,updated=? WHERE uid=?",(time.time(),u['id']))
   c.execute("INSERT INTO review_audit(uid,decision,checks,ts) VALUES(?,'submitted',?,?)",(u['id'],json.dumps({'demo_documents':ONBOARD_DOCS,'selfie_demo':True}),time.time()))
   return review_info(c,u['id'])
  if row['purpose']!='withdraw': raise HTTPException(403,'Prueba no corresponde a esta sesión')
  if not qualified(c,u['id']) or wallet(c,u['id'])<row['cents']: raise HTTPException(409,'Cuenta no autorizada o saldo demo insuficiente')
  c.execute('DELETE FROM demo_face_challenges WHERE token=?',(h,))
  c.execute('INSERT INTO demo_withdrawals(uid,cents,ts) VALUES(?,?,?)',(u['id'],row['cents'],time.time()))
  return {'demo_only':True,'money_sent':False,'wallet_demo_cents':wallet(c,u['id'])}
@app.post('/api/withdraw-demo/start')
def withdraw_demo(data:DemoWithdraw,r:Request):
 with tx() as c:
  u=user(c,r)
  if u['role']!='driver' or not qualified(c,u['id']): raise HTTPException(403,'Cuenta no autorizada')
  if wallet(c,u['id'])<data.cents: raise HTTPException(400,'Saldo demo insuficiente')
  return face_challenge(c,u,'withdraw',hashlib.sha256(r.cookies.get(cookie_name(r),'').encode()).hexdigest(),data.cents)


# Device passkeys: genuine WebAuthn signatures, separate from simulated facial checks.
# Only this fixed HTTPS origin may enroll or authenticate credentials.
PASSKEY_ORIGIN=os.getenv('UBERVZLA_ORIGIN','https://ubervzla-demo.onrender.com').rstrip('/')
PASSKEY_RP=PASSKEY_ORIGIN.removeprefix('https://')
class PasskeyEnroll(BaseModel):
 password:str=Field(min_length=8,max_length=100)
class PasskeyLogin(BaseModel):
 login:str=Field(min_length=3,max_length=32)
class PasskeyFinish(BaseModel):
 request_id:str=Field(min_length=20,max_length=128)
 credential:dict

def passkey_lib(r):
 if portal(r)!='driver' or r.headers.get('origin')!=PASSKEY_ORIGIN:
  raise HTTPException(403,'Abre UBERVZLA Driver desde su dirección HTTPS oficial')
 try:
  import webauthn as w
  from webauthn.helpers import structs as st
 except ImportError:
  raise HTTPException(503,'Acceso rápido no disponible; usa el acceso normal')
 return w,st

def pk_session_binding(r):
 return hashlib.sha256(r.cookies.get('ubervzla_driver','').encode()).hexdigest()

def pk_request(c,uid,purpose,challenge,binding):
 now=time.time()
 c.execute('DELETE FROM passkey_requests WHERE expires<=?',(now,))
 if c.execute('SELECT COUNT(*) FROM passkey_requests WHERE uid=? AND purpose=?',(uid,purpose)).fetchone()[0]>=8:
  raise HTTPException(429,'Demasiadas solicitudes. Intenta más tarde.')
 rid=secrets.token_urlsafe(32)
 c.execute('INSERT INTO passkey_requests VALUES(?,?,?,?,?,?)',(rid,uid,purpose,challenge,now+120,binding))
 return rid

def pk_get(c,rid,purpose,binding):
 row=c.execute('SELECT * FROM passkey_requests WHERE id=? AND purpose=? AND expires>? AND binding=?',(rid,purpose,time.time(),binding)).fetchone()
 if not row: raise HTTPException(400,'Solicitud vencida o inválida. Vuelve a empezar.')
 return row

@app.post('/api/passkey/enroll/start')
def passkey_enroll_start(data:PasskeyEnroll,r:Request):
 w,st=passkey_lib(r)
 with tx() as c:
  u=user(c,r)
  if not qualified(c,u['id']): raise HTTPException(403,'Solo cuentas aprobadas para pruebas')
  if not hmac.compare_digest(hashpw(data.password,u['pw'].split(':')[0]),u['pw']): raise HTTPException(401,'Contraseña incorrecta')
  rows=c.execute('SELECT id FROM driver_passkeys WHERE uid=?',(u['id'],)).fetchall()
  if len(rows)>=5: raise HTTPException(409,'Máximo cinco llaves. Elimina las anteriores antes de continuar.')
  opts=w.generate_registration_options(rp_id=PASSKEY_RP,rp_name='UBERVZLA Driver',user_id=str(u['id']).encode(),user_name=u['login'],user_display_name=u['login'],attestation=st.AttestationConveyancePreference.NONE,authenticator_selection=st.AuthenticatorSelectionCriteria(authenticator_attachment=st.AuthenticatorAttachment.PLATFORM,resident_key=st.ResidentKeyRequirement.REQUIRED,user_verification=st.UserVerificationRequirement.REQUIRED),exclude_credentials=[st.PublicKeyCredentialDescriptor(id=x['id']) for x in rows],timeout=90000)
  rid=pk_request(c,u['id'],'enroll',opts.challenge,pk_session_binding(r))
  return {'request_id':rid,'options':json.loads(w.options_to_json(opts))}

@app.post('/api/passkey/enroll/finish')
def passkey_enroll_finish(data:PasskeyFinish,r:Request):
 w,_=passkey_lib(r)
 with tx() as c:
  u=user(c,r)
  row=pk_get(c,data.request_id,'enroll',pk_session_binding(r))
  if row['uid']!=u['id'] or not qualified(c,u['id']): raise HTTPException(403,'Cuenta no autorizada')
  if c.execute('SELECT COUNT(*) FROM driver_passkeys WHERE uid=?',(u['id'],)).fetchone()[0]>=5: raise HTTPException(409,'Máximo cinco llaves')
  try:
   v=w.verify_registration_response(credential=data.credential,expected_challenge=row['challenge'],expected_origin=PASSKEY_ORIGIN,expected_rp_id=PASSKEY_RP,require_user_verification=True)
   c.execute('INSERT INTO driver_passkeys VALUES(?,?,?,?)',(v.credential_id,u['id'],v.credential_public_key,v.sign_count))
  except Exception:
   raise HTTPException(400,'No se pudo verificar o registrar la llave del dispositivo')
  c.execute('DELETE FROM passkey_requests WHERE id=?',(row['id'],))
  return {'registered':True}

@app.post('/api/passkey/login/start')
def passkey_login_start(data:PasskeyLogin,r:Request):
 w,st=passkey_lib(r)
 with tx() as c:
  u=c.execute("SELECT * FROM users WHERE login=? AND role='driver'",(data.login.lower(),)).fetchone()
  rows=c.execute('SELECT id FROM driver_passkeys WHERE uid=?',(u['id'],)).fetchall() if u and qualified(c,u['id']) else []
  if not rows: raise HTTPException(401,'Acceso rápido no disponible. Usa el acceso normal.')
  opts=w.generate_authentication_options(rp_id=PASSKEY_RP,allow_credentials=[st.PublicKeyCredentialDescriptor(id=x['id']) for x in rows],user_verification=st.UserVerificationRequirement.REQUIRED,timeout=90000)
  nonce=secrets.token_urlsafe(32)
  rid=pk_request(c,u['id'],'login',opts.challenge,hashlib.sha256(nonce.encode()).hexdigest())
  res=JSONResponse({'request_id':rid,'options':json.loads(w.options_to_json(opts))},headers={'Cache-Control':'no-store'})
  res.set_cookie('uv_pk_login',nonce,max_age=120,httponly=True,secure=True,samesite='strict',path='/api/passkey/login')
  return res

@app.post('/api/passkey/login/finish')
def passkey_login_finish(data:PasskeyFinish,r:Request):
 w,_=passkey_lib(r)
 with tx() as c:
  row=pk_get(c,data.request_id,'login',hashlib.sha256(r.cookies.get('uv_pk_login','').encode()).hexdigest())
  u=c.execute("SELECT * FROM users WHERE id=? AND role='driver'",(row['uid'],)).fetchone()
  if not u or not qualified(c,u['id']): raise HTTPException(403,'Cuenta no autorizada')
  try:
   cid=w.base64url_to_bytes(data.credential['rawId'])
   key=c.execute('SELECT * FROM driver_passkeys WHERE id=? AND uid=?',(cid,u['id'])).fetchone()
   if not key: raise ValueError('unknown credential')
   response=data.credential.get('response',{})
   if response.get('userHandle') and w.base64url_to_bytes(response['userHandle'])!=str(u['id']).encode(): raise ValueError('wrong user handle')
   v=w.verify_authentication_response(credential=data.credential,expected_challenge=row['challenge'],expected_origin=PASSKEY_ORIGIN,expected_rp_id=PASSKEY_RP,credential_public_key=key['pubkey'],credential_current_sign_count=key['sign_count'],require_user_verification=True)
   if v.credential_id!=cid: raise ValueError('credential mismatch')
  except Exception:
   raise HTTPException(401,'No se pudo verificar la llave del dispositivo')
  c.execute('UPDATE driver_passkeys SET sign_count=? WHERE id=?',(v.new_sign_count,cid))
  c.execute('DELETE FROM passkey_requests WHERE id=?',(row['id'],))
  res=session(c,u);res.delete_cookie('uv_pk_login',path='/api/passkey/login',secure=True,httponly=True,samesite='strict');return res

@app.post('/api/passkey/revoke')
def passkey_revoke(data:PasskeyEnroll,r:Request):
 passkey_lib(r)
 with tx() as c:
  u=user(c,r)
  if not hmac.compare_digest(hashpw(data.password,u['pw'].split(':')[0]),u['pw']): raise HTTPException(401,'Contraseña incorrecta')
  c.execute('DELETE FROM driver_passkeys WHERE uid=?',(u['id'],))
  c.execute('DELETE FROM passkey_requests WHERE uid=?',(u['id'],))
  return {'revoked':True}

# v0.8: controlled onboarding foundation; all legacy simulated mutations are disabled.
from cryptography.fernet import Fernet, InvalidToken
import base64, binascii, re
from fastapi.responses import Response

DOCS = ('identity','license','medical','title','circulation','insurance','background','vehicle','selfie')
MAX_FILE=3*1024*1024

def foundation_init():
 with tx() as c:
  c.execute('CREATE TABLE IF NOT EXISTS intake_invites_used(digest TEXT PRIMARY KEY,used REAL NOT NULL)')
  c.execute('CREATE TABLE IF NOT EXISTS intake_profiles(uid INTEGER PRIMARY KEY REFERENCES users(id), payload BLOB NOT NULL, submitted INTEGER NOT NULL DEFAULT 0, updated REAL NOT NULL)')
  c.execute('CREATE TABLE IF NOT EXISTS intake_files(uid INTEGER REFERENCES users(id), kind TEXT, payload BLOB NOT NULL, mime TEXT NOT NULL, updated REAL NOT NULL, PRIMARY KEY(uid,kind))')
  c.execute('CREATE TABLE IF NOT EXISTS intake_contact(uid INTEGER REFERENCES users(id), channel TEXT, fingerprint TEXT, provider_sid TEXT, verified INTEGER DEFAULT 0, sent REAL DEFAULT 0, window REAL DEFAULT 0, sends INTEGER DEFAULT 0, attempts INTEGER DEFAULT 0, nonce TEXT, PRIMARY KEY(uid,channel))')
  c.execute('UPDATE users SET online=0')
  c.execute("UPDATE driver_reviews SET status='pending',submitted=0,expires=0,checks='{}'")

def vault():
 if os.getenv('UBERVZLA_INTAKE_ENABLED')!='1': raise HTTPException(503,'Recepción de documentos desactivada por seguridad')
 path=os.getenv('UBERVZLA_FOUNDATION_DB','')
 if not path or not Path(path).is_absolute() or not str(Path(path).resolve()).startswith('/var/data/'):
  raise HTTPException(503,'Configura almacenamiento persistente privado antes de recibir datos')
 try: return Fernet(os.environ['UBERVZLA_VAULT_KEY'].encode())
 except (KeyError, ValueError): raise HTTPException(503,'Almacenamiento cifrado no configurado')

@app.middleware('http')
async def production_guard(request, call_next):
 p=request.url.path.rstrip('/') or '/'
 if p.startswith('/api/') and request.method in ('GET','HEAD') and p not in ('/api/intake/status','/api/intake/admin','/api/support/contact'):
  return JSONResponse({'detail':'Módulo no habilitado'},status_code=403)
 if p.startswith('/api/') and request.method not in ('GET','HEAD'):
  if p not in ('/api/register','/api/login','/api/logout','/api/intake/profile','/api/intake/file','/api/intake/submit','/api/intake/contact/send','/api/intake/contact/check'):
   return JSONResponse({'detail':'Operación bloqueada: falta integración de seguridad o pagos real'},status_code=403)
  if request.headers.get('origin') not in (PASSKEY_ORIGIN,):
   return JSONResponse({'detail':'Origen no autorizado'},status_code=403)
  if p in ('/api/register','/api/login','/api/intake/profile','/api/intake/file','/api/intake/submit','/api/intake/contact/send','/api/intake/contact/check'):
   try: vault()
   except HTTPException as e: return JSONResponse({'detail':e.detail},status_code=e.status_code)
  if p in ('/api/register','/api/login') and request.headers.get('X-Portal')!='driver':
   return JSONResponse({'detail':'Este portal aún no está habilitado'},status_code=403)
  if p=='/api/intake/file':
   try: size=int(request.headers.get('content-length','0'))
   except ValueError: size=0
   if not 0<size<MAX_FILE*2: return JSONResponse({'detail':'Tamaño inválido'},status_code=413)
 response=await call_next(request)
 response.headers['Cache-Control']='no-store'
 response.headers['X-Content-Type-Options']='nosniff'
 response.headers['Referrer-Policy']='no-referrer'
 response.headers['X-Frame-Options']='DENY'
 return response

class IntakeProfile(BaseModel):
 full_name:str=Field(min_length=3,max_length=100)
 identity:str=Field(pattern=r'^[VE]-[0-9]{5,10}$')
 phone:str=Field(pattern=r'^\+58[0-9]{10}$')
 email:str=Field(min_length=5,max_length=160,pattern=r'^[^\s@]+@[^\s@]+\.[^\s@]+$')
 state:str=Field(min_length=2,max_length=80)
 municipality:str=Field(min_length=2,max_length=80)
 vehicle:str=Field(pattern=r'^(car|moto)$')
 plate:str=Field(min_length=3,max_length=12)
 license_expiry:date
 medical_expiry:date
 insurance_expiry:date
 consent:bool

class IntakeFile(BaseModel):
 kind:str
 content:str=Field(max_length=MAX_FILE*2)

@app.get('/api/intake/status')
def intake_status(r:Request):
 with tx() as c:
  u=user(c,r)
  if u['role']!='driver': raise HTTPException(403,'Solo aspirantes')
  row=c.execute('SELECT submitted FROM intake_profiles WHERE uid=?',(u['id'],)).fetchone()
  files=[x['kind'] for x in c.execute('SELECT kind FROM intake_files WHERE uid=?',(u['id'],))]
  return {'profile_saved':bool(row),'submitted':bool(row and row['submitted']),'files':files,'contacts':contact_status(c,u['id']),'contact_provider_configured':bool(verify_config()),'document_upload_enabled':os.getenv('UBERVZLA_DOCUMENT_UPLOAD_ENABLED')=='1','eligible':False,'status':'awaiting_verification' if row and row['submitted'] else 'incomplete'}

def intake_user(c,r):
 u=user(c,r)
 if u['role']!='driver': raise HTTPException(403,'Solo aspirantes')
 row=c.execute('SELECT submitted FROM intake_profiles WHERE uid=?',(u['id'],)).fetchone()
 if row and row['submitted']: raise HTTPException(409,'Expediente enviado; solicita una corrección al administrador')
 return u,row

@app.post('/api/intake/profile')
def intake_profile(data:IntakeProfile,r:Request):
 key=vault()
 if not data.consent: raise HTTPException(400,'Debes aceptar el tratamiento de datos')
 if min(data.license_expiry,data.medical_expiry,data.insurance_expiry)<date.today(): raise HTTPException(400,'Documentación vencida')
 with tx() as c:
  u,_=intake_user(c,r)
  if u['vehicle']!=data.vehicle: raise HTTPException(400,'El vehículo debe coincidir con el registro')
  prior=c.execute('SELECT payload FROM intake_profiles WHERE uid=?',(u['id'],)).fetchone()
  if prior:
   old=json.loads(key.decrypt(prior['payload']))
   if any(old.get(k)!=getattr(data,k) for k in ('phone','email')):
    c.execute('DELETE FROM intake_contact WHERE uid=?',(u['id'],))
    c.execute('DELETE FROM intake_files WHERE uid=?',(u['id'],))
  c.execute('INSERT INTO intake_profiles(uid,payload,submitted,updated) VALUES(?,?,0,?) ON CONFLICT(uid) DO UPDATE SET payload=excluded.payload,updated=excluded.updated',(u['id'],key.encrypt(data.model_dump_json().encode()),time.time()))
 return {'saved':True}

@app.post('/api/intake/file')
def intake_file(data:IntakeFile,r:Request):
 key=vault()
 if os.getenv('UBERVZLA_DOCUMENT_UPLOAD_ENABLED')!='1': raise HTTPException(503,'Recepción de documentos no habilitada')
 if data.kind not in DOCS: raise HTTPException(400,'Documento inválido')
 try: raw=base64.b64decode(data.content,validate=True)
 except (ValueError,binascii.Error): raise HTTPException(400,'Archivo inválido')
 if not 0<len(raw)<=MAX_FILE: raise HTTPException(413,'Máximo 3 MB por archivo')
 if raw.startswith(b'\xff\xd8\xff'): mime='image/jpeg'
 elif raw.startswith(b'\x89PNG\r\n\x1a\n'): mime='image/png'
 elif raw.startswith(b'%PDF-') and data.kind!='selfie': mime='application/pdf'
 else: raise HTTPException(400,'Solo JPG, PNG o PDF; selfie solo imagen')
 with tx() as c:
  u,row=intake_user(c,r)
  if not row: raise HTTPException(409,'Completa los datos primero')
  if not all(contact_status(c,u['id']).values()): raise HTTPException(409,'Verifica teléfono y correo antes de cargar documentos')
  if data.kind=='selfie':
   found={x['kind'] for x in c.execute('SELECT kind FROM intake_files WHERE uid=?',(u['id'],))}
   if not set(DOCS[:-1])<=found: raise HTTPException(409,'Completa los documentos antes de la selfie')
  else: c.execute("DELETE FROM intake_files WHERE uid=? AND kind='selfie'",(u['id'],))
  c.execute('INSERT INTO intake_files VALUES(?,?,?,?,?) ON CONFLICT(uid,kind) DO UPDATE SET payload=excluded.payload,mime=excluded.mime,updated=excluded.updated',(u['id'],data.kind,key.encrypt(raw),mime,time.time()))
 return {'received':True,'verified':False}

@app.post('/api/intake/submit')
def intake_submit(r:Request):
 vault()
 if os.getenv('UBERVZLA_DOCUMENT_UPLOAD_ENABLED')!='1': raise HTTPException(503,'Recepción de documentos no habilitada')
 with tx() as c:
  u,row=intake_user(c,r)
  found={x['kind'] for x in c.execute('SELECT kind FROM intake_files WHERE uid=?',(u['id'],))}
  if not all(contact_status(c,u['id']).values()): raise HTTPException(409,'Verifica teléfono y correo')
  if not row or found!=set(DOCS): raise HTTPException(409,'Expediente incompleto')
  c.execute('UPDATE intake_profiles SET submitted=1,updated=? WHERE uid=?',(time.time(),u['id']))
 return {'submitted':True,'eligible':False,'status':'awaiting_verification'}

@app.get('/api/intake/admin')
def intake_admin(r:Request):
 admin_auth(r);key=vault()
 with tx() as c:
  result=[]
  for x in c.execute('SELECT uid,payload,submitted,updated FROM intake_profiles ORDER BY updated DESC LIMIT 100'):
   data=json.loads(key.decrypt(x['payload'])); files=[z['kind'] for z in c.execute('SELECT kind FROM intake_files WHERE uid=?',(x['uid'],))]
   result.append({'id':x['uid'],'name':data['full_name'],'vehicle':data['vehicle'],'state':data['state'],'submitted':bool(x['submitted']),'files':files,'contacts':contact_status(c,x['uid']),'eligible':False})
  return {'applicants':result,'approval_enabled':False}


@app.get('/soporte')
@app.get('/support')
def support_page():
 return FileResponse(BASE/'support.html',media_type='text/html')

@app.get('/api/support/contact')
def support_contact():
 email=os.getenv('UBERVZLA_SUPPORT_EMAIL','').strip()
 return {'email':email if re.fullmatch(r"[A-Za-z0-9._+%-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",email) else None}


# Contact verification: provider responses only, no local bypass.
from urllib.request import Request as HTTPRequest, urlopen
from urllib.parse import urlencode
from urllib.error import HTTPError, URLError

def verify_config():
 sid=os.getenv('UBERVZLA_VERIFY_SERVICE_SID',''); kid=os.getenv('UBERVZLA_VERIFY_KEY_SID',''); secret=os.getenv('UBERVZLA_VERIFY_KEY_SECRET','')
 return (sid,kid,secret) if re.fullmatch(r'VA[0-9a-fA-F]{32}',sid) and re.fullmatch(r'SK[0-9a-fA-F]{32}',kid) and secret else None

def verify_request(endpoint, fields):
 config=verify_config()
 if not config: raise HTTPException(503,'Proveedor de códigos aún no configurado')
 sid,kid,secret=config
 auth=base64.b64encode((kid+':'+secret).encode()).decode()
 req=HTTPRequest('https://verify.twilio.com/v2/Services/'+sid+'/'+endpoint,data=urlencode(fields).encode(),headers={'Authorization':'Basic '+auth,'Content-Type':'application/x-www-form-urlencoded'},method='POST')
 try:
  with urlopen(req,timeout=12) as res: return json.loads(res.read(65536))
 except HTTPError as e:
  if e.code==429: raise HTTPException(429,'Demasiadas solicitudes. Intenta más tarde')
  if e.code in (400,404) and endpoint=='VerificationCheck': raise HTTPException(400,'Código inválido o vencido')
  raise HTTPException(502,'No se pudo completar la verificación con el proveedor')
 except (URLError,TimeoutError,ValueError): raise HTTPException(502,'Servicio de verificación no disponible')

def contact_status(c,uid):
 rows={x['channel']:bool(x['verified']) for x in c.execute('SELECT channel,verified FROM intake_contact WHERE uid=?',(uid,))}
 return {k:rows.get(k,False) for k in ('phone','email')}

def contact_value(c,uid,channel,key):
 row=c.execute('SELECT payload FROM intake_profiles WHERE uid=?',(uid,)).fetchone()
 if not row: raise HTTPException(409,'Guarda los datos primero')
 value=json.loads(key.decrypt(row['payload']))[channel]
 fingerprint=hmac.new(os.environ['UBERVZLA_VAULT_KEY'].encode(),(channel+':'+value).encode(),hashlib.sha256).hexdigest()
 return value,fingerprint

class ContactSend(BaseModel):
 channel:str=Field(pattern=r'^(phone|email)$')
class ContactCheck(ContactSend):
 code:str=Field(pattern=r'^[0-9]{4,10}$')

@app.post('/api/intake/contact/send')
def contact_send(data:ContactSend,r:Request):
 key=vault()
 if not verify_config(): raise HTTPException(503,'Proveedor de códigos aún no configurado')
 with tx() as c:
  u,_=intake_user(c,r);uid=u['id']; value,fp=contact_value(c,uid,data.channel,key); now=time.time()
  row=c.execute('SELECT * FROM intake_contact WHERE uid=? AND channel=?',(uid,data.channel)).fetchone()
  if row and row['verified']: return {'verified':True}
  if row and now-row['sent']<60: raise HTTPException(429,'Espera 60 segundos antes de reenviar')
  window=row['window'] if row and now-row['window']<3600 else now
  sends=row['sends'] if row and window==row['window'] else 0
  if sends>=3: raise HTTPException(429,'Límite de envíos por hora alcanzado')
  nonce=secrets.token_hex(16)
  c.execute('INSERT INTO intake_contact VALUES(?,?,?,NULL,0,?,?,?,0,?) ON CONFLICT(uid,channel) DO UPDATE SET fingerprint=excluded.fingerprint,provider_sid=NULL,verified=0,sent=excluded.sent,window=excluded.window,sends=excluded.sends,attempts=0,nonce=excluded.nonce',(uid,data.channel,fp,now,window,sends+1,nonce))
 result=verify_request('Verifications',{'To':value,'Channel':'sms' if data.channel=='phone' else 'email'})
 sid=result.get('sid','')
 if result.get('status')!='pending' or not re.fullmatch(r'VE[0-9a-fA-F]{32}',sid): raise HTTPException(502,'El proveedor no confirmó el envío')
 with tx() as c:
  n=c.execute('UPDATE intake_contact SET provider_sid=? WHERE uid=? AND channel=? AND nonce=? AND fingerprint=?',(sid,uid,data.channel,nonce,fp)).rowcount
  if not n: raise HTTPException(409,'Los datos cambiaron. Solicita un nuevo código')
 return {'sent':True,'verified':False}

@app.post('/api/intake/contact/check')
def contact_check(data:ContactCheck,r:Request):
 key=vault()
 with tx() as c:
  u,_=intake_user(c,r);uid=u['id']; value,fp=contact_value(c,uid,data.channel,key)
  row=c.execute('SELECT * FROM intake_contact WHERE uid=? AND channel=?',(uid,data.channel)).fetchone()
  if row and row['verified']: return {'verified':True}
  if not row or row['fingerprint']!=fp or not row['provider_sid'] or time.time()-row['sent']>600: raise HTTPException(409,'Solicita un nuevo código')
  if row['attempts']>=5: raise HTTPException(429,'Límite de intentos alcanzado. Solicita un nuevo código')
  c.execute('UPDATE intake_contact SET attempts=attempts+1 WHERE uid=? AND channel=?',(uid,data.channel));sid=row['provider_sid'];nonce=row['nonce']
 result=verify_request('VerificationCheck',{'VerificationSid':sid,'Code':data.code})
 if result.get('status')!='approved' or result.get('valid') is not True or result.get('sid')!=sid: raise HTTPException(400,'Código no aprobado')
 with tx() as c:
  n=c.execute('UPDATE intake_contact SET verified=1 WHERE uid=? AND channel=? AND nonce=? AND fingerprint=? AND provider_sid=?',(uid,data.channel,nonce,fp,sid)).rowcount
  if not n: raise HTTPException(409,'Los datos cambiaron. Solicita un nuevo código')
 return {'verified':True}

from driver_test import router as test_router
app.include_router(test_router)
