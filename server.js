// BTC 15-Min Predictor V2.1 backend. Node 18+ (Node 22+ recommended: built-in WebSocket). No dependencies.
// Serves the app and relays market data the browser cannot fetch directly (CORS / sandbox limits).
// Run:  node server.js     then open http://localhost:8080   (PORT env var overrides)
// MOCK=1 node server.js    serves clearly labelled synthetic data for offline testing only.
'use strict';
const http=require('http'),fs=require('fs'),path=require('path');
const PORT=+process.env.PORT||8080,MOCK=process.env.MOCK==='1';
const CB='https://api.exchange.coinbase.com/products/BTC-USD',KR='https://api.kraken.com/0/public';
const KALSHI=['https://external-api.kalshi.com/trade-api/v2','https://api.elections.kalshi.com/trade-api/v2'];
const sleep=ms=>new Promise(r=>setTimeout(r,ms));

const st={started:Date.now(),price:null,src:null,at:0,lat:0,errors:[],
  up:{coinbase_ws:{status:'idle',last:0,p:null,n:0},kraken_ws:{status:'idle',last:0,p:null,n:0},rest:{status:'standby',last:0,p:null,n:0}},
  hist:{60:{c:[],src:'',at:0,busy:null,err:''},300:{c:[],src:'',at:0,busy:null,err:''}},kalshi:{at:0,data:null,err:'',host:''}};
const clients=new Set();
function err(src,msg){const m=String(msg).slice(0,240),L=st.errors[0];if(L&&L.src===src&&L.msg===m){L.n++;L.t=Date.now();return}st.errors.unshift({t:Date.now(),src,msg:m,n:1});st.errors.length=Math.min(st.errors.length,40);console.warn(new Date().toISOString(),src,m)}
async function jget(url,ms=8000){const ac=new AbortController(),t=setTimeout(()=>ac.abort(),ms);
  try{const r=await fetch(url,{signal:ac.signal,headers:{'User-Agent':'btc15-predictor/2.1','Accept':'application/json'}});
    if(!r.ok){const e=new Error(r.status===429?'rate limited (HTTP 429)':`HTTP ${r.status}`);e.status=r.status;throw e}return await r.json()}
  catch(e){if(e.name==='AbortError')throw new Error(`timed out after ${ms/1e3}s`);throw e}finally{clearTimeout(t)}}

/* ---------- live price: Coinbase WS > Kraken WS > REST polling ---------- */
const fresh=s=>Date.now()-s.last<6000;
function active(){return fresh(st.up.coinbase_ws)?'coinbase_ws':fresh(st.up.kraken_ws)?'kraken_ws':fresh(st.up.rest)?'rest':null}
const LABEL={coinbase_ws:'Coinbase WebSocket',kraken_ws:'Kraken WebSocket'};
function tick(key,p,v,lat,label){const s=st.up[key];s.last=Date.now();s.p=p;s.n=0;if(active()!==key)return;
  st.price=p;st.src=label||LABEL[key];st.at=Date.now();st.lat=lat||0;
  const msg=`data: ${JSON.stringify({p,v:v||0,src:st.src,t:st.at,lat:st.lat})}\n\n`;for(const c of clients)c.write(msg)}
function ws(key,url,sub,parse){const s=st.up[key];
  if(typeof WebSocket==='undefined'){s.status='unavailable: this Node version has no WebSocket (use Node 22+); REST polling covers it';return}
  let sock;try{sock=new WebSocket(url)}catch(e){err(key,'open failed: '+e.message);return retry()}
  s.status='connecting';let got=false;const to=setTimeout(()=>{if(!got){err(key,'no data within 15s');try{sock.close()}catch(_){}}},15000);
  sock.onopen=()=>{s.status='open';sock.send(JSON.stringify(sub))};
  sock.onmessage=e=>{let m;try{m=JSON.parse(e.data)}catch(_){return}const r=parse(m);if(!r)return;got=true;s.status='live';if(r.p)tick(key,r.p,r.v,r.lat);else s.last=Math.max(s.last,0)};
  sock.onerror=()=>err(key,'socket error');
  sock.onclose=()=>{clearTimeout(to);clearInterval(wd);retry()};
  const wd=setInterval(()=>{if(got&&Date.now()-s.last>30000){err(key,'no price for 30s, reconnecting');try{sock.close()}catch(_){}}},10000);
  function retry(){const d=Math.min(60000,1000*2**s.n)+Math.random()*500;s.n=Math.min(s.n+1,6);s.status=`reconnecting in ${Math.round(d/1000)}s`;setTimeout(()=>ws(key,url,sub,parse),d)}
}
function startLive(){
  ws('coinbase_ws','wss://ws-feed.exchange.coinbase.com',{type:'subscribe',product_ids:['BTC-USD'],channels:['ticker','heartbeat']},
    m=>m.type==='ticker'&&m.price?{p:+m.price,v:+m.last_size||0,lat:Math.max(0,Date.now()-(Date.parse(m.time)||Date.now()))}:m.type==='heartbeat'?{}:null);
  ws('kraken_ws','wss://ws.kraken.com/v2',{method:'subscribe',params:{channel:'trade',symbol:['BTC/USD']}},
    m=>{if(m.channel!=='trade'||!Array.isArray(m.data)||!m.data.length)return m.channel==='heartbeat'?{}:null;if(m.type==='snapshot')return{};const d=m.data[m.data.length-1];
      return{p:+d.price,v:m.data.reduce((a,x)=>a+(+x.qty||0),0),lat:Math.max(0,Date.now()-(Date.parse(d.timestamp)||Date.now()))}});
  (async()=>{const s=st.up.rest;for(;;){await sleep(2000);if(fresh(st.up.coinbase_ws)||fresh(st.up.kraken_ws)){s.status='standby';continue}
    try{const j=await jget(CB+'/ticker',5000);s.status='live (Coinbase REST)';tick('rest',+j.price,0,Math.max(0,Date.now()-(Date.parse(j.time)||Date.now())),'Coinbase REST')}
    catch(e){err('coinbase_rest',e.message);try{const j=await jget(KR+'/Ticker?pair=XBTUSD',5000);const k=Object.keys(j.result)[0];s.status='live (Kraken REST)';tick('rest',+j.result[k].c[0],0,0,'Kraken REST')}
      catch(e2){err('kraken_rest',e2.message);s.status='failing';await sleep(Math.min(30000,2000*2**s.n++))}}}})();
}

/* ---------- history cache (Coinbase pages, Kraken fallback) ---------- */
const DAYS={60:7,300:90};
async function fillHistory(gran){const H=st.hist[gran];if(H.busy)return H.busy;
  H.busy=(async()=>{const now=Math.floor(Date.now()/1000),from=Math.max(now-DAYS[gran]*86400,H.c.length?H.c[H.c.length-1][0]:0),span=gran*300,add=[];
    try{for(let a=from;a<now;a+=span){let tries=0;for(;;){try{const j=await jget(`${CB}/candles?granularity=${gran}&start=${new Date(a*1e3).toISOString()}&end=${new Date(Math.min(a+span,now)*1e3).toISOString()}`,10000);
          for(const[t,l,h,o,c,v]of j)add.push([t,o,h,l,c,v]);break}catch(e){if(++tries>=4)throw e;await sleep(e.status===429?1500*2**tries:500*2**tries)}}await sleep(130)}H.src='Coinbase'}
    catch(e){err('history_'+gran,'Coinbase: '+e.message+' (trying Kraken)');
      try{const j=await jget(`${KR}/OHLC?pair=XBTUSD&interval=${gran/60}`,10000);if(j.error&&j.error.length)throw new Error(j.error.join(', '));const k=Object.keys(j.result).find(x=>x!=='last');
        for(const r of j.result[k])add.push([+r[0],+r[1],+r[2],+r[3],+r[4],+r[6]]);H.src='Kraken (latest 720 bars only)'}catch(e2){H.err='Coinbase and Kraken both failed: '+e2.message;err('history_'+gran,'Kraken: '+e2.message);throw e2}}
    const m=new Map();for(const r of H.c)m.set(r[0],r);for(const r of add)m.set(r[0],r);
    H.c=[...m.values()].filter(r=>r[0]>=now-DAYS[gran]*86400-gran&&r[0]+gran<=now).sort((a,b)=>a[0]-b[0]);H.at=Date.now();H.err=''})().finally(()=>{H.busy=null});
  return H.busy}

/* ---------- Kalshi KXBTC15M ---------- */
async function kalshi(){const K=st.kalshi;if(Date.now()-K.at<2000&&K.data)return K.data;let last;
  for(const h of KALSHI){try{const j=await jget(`${h}/markets?series_ticker=KXBTC15M&status=open&limit=20`,6000);K.data={markets:j.markets||[],host:h,fetched:Date.now()};K.at=Date.now();K.err='';K.host=h;return K.data}catch(e){last=e;err('kalshi',h.replace('https://','')+': '+e.message)}}
  K.err=last?last.message:'failed';throw last}

/* ---------- mock (explicit test mode only) ---------- */
function startMock(){let p=48000;const rn=()=>Math.sqrt(-2*Math.log(Math.random()||1e-9))*Math.cos(2*Math.PI*Math.random());
  const now=Math.floor(Date.now()/60000)*60;for(const g of[60,300]){const H=st.hist[g];let q=p;for(let t=now-DAYS[g]*86400;t+g<=now;t+=g){const o=q;q*=Math.exp(rn()*.0009*Math.sqrt(g/60));H.c.push([t,o,Math.max(o,q)*1.0003,Math.min(o,q)*.9997,q,5+Math.random()*10])}H.src='MOCK (synthetic test data)';H.at=Date.now()}
  p=st.hist[60].c[st.hist[60].c.length-1][4];st.up.coinbase_ws.status='MOCK';
  setInterval(()=>{p*=Math.exp(rn()*.00012);st.up.coinbase_ws.last=Date.now();tick('coinbase_ws',p,Math.random(),5,'MOCK (synthetic test data)')},1000);
  st.kalshi.data=null;kalshi=async()=>{const w=Math.floor(Date.now()/900000)*900000,end=new Date(w+900000).toISOString(),mid=Math.min(.95,Math.max(.05,.5+(p-st.hist[60].c.at(-1)[4])/200));
    return{host:'MOCK',fetched:Date.now(),markets:[{ticker:'KXBTC15M-MOCK-'+(w/1000),event_ticker:'KXBTC15M-MOCK',status:'active',open_time:new Date(w).toISOString(),close_time:end,expected_expiration_time:end,floor_strike:+st.hist[60].c.at(-1)[4].toFixed(2),strike_type:'greater_or_equal',
      yes_bid_dollars:(mid-.01).toFixed(4),yes_ask_dollars:(mid+.01).toFixed(4),no_bid_dollars:(1-mid-.01).toFixed(4),no_ask_dollars:(1-mid+.01).toFixed(4),last_price_dollars:mid.toFixed(4),rules_primary:'MOCK market for testing. Not a real Kalshi contract.'}]}}}

/* ---------- http ---------- */
const INDEX=path.join(__dirname,'index.html');
function send(res,code,obj,type='application/json'){res.writeHead(code,{'Content-Type':type,'Access-Control-Allow-Origin':'*','Cache-Control':'no-store'});res.end(type==='application/json'?JSON.stringify(obj):obj)}
http.createServer(async(req,res)=>{const u=new URL(req.url,'http://x');
  try{
    if(req.method==='OPTIONS'){res.writeHead(204,{'Access-Control-Allow-Origin':'*','Access-Control-Allow-Headers':'*'});return res.end()}
    if(u.pathname==='/'||u.pathname==='/index.html'){return send(res,200,fs.readFileSync(INDEX),'text/html; charset=utf-8')}
    if(u.pathname==='/api/health')return send(res,200,{ok:true,version:'2.1',mock:MOCK,node:process.version,ws:typeof WebSocket!=='undefined'});
    if(u.pathname==='/api/price')return send(res,200,{p:st.price,src:st.src,t:st.at,lat:st.lat,age:st.at?Date.now()-st.at:null});
    if(u.pathname==='/api/stream'){res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache','Connection':'keep-alive','Access-Control-Allow-Origin':'*','X-Accel-Buffering':'no'});
      res.write('retry: 3000\n\n');if(st.price&&Date.now()-st.at<10000)res.write(`data: ${JSON.stringify({p:st.price,v:0,src:st.src,t:st.at,lat:st.lat})}\n\n`);
      clients.add(res);const hb=setInterval(()=>res.write(': hb\n\n'),15000);req.on('close',()=>{clearInterval(hb);clients.delete(res)});return}
    if(u.pathname==='/api/history'){const gran=+u.searchParams.get('gran');if(!DAYS[gran])return send(res,400,{error:'gran must be 60 or 300'});
      const H=st.hist[gran];if(!MOCK&&(Date.now()-H.at>60000||!H.c.length)){try{await fillHistory(gran)}catch(e){if(!H.c.length)return send(res,502,{error:H.err||e.message})}}
      const since=+u.searchParams.get('since')||0;return send(res,200,{src:H.src,at:H.at,candles:H.c.filter(r=>r[0]>=since)})}
    if(u.pathname==='/api/kalshi'){try{return send(res,200,await kalshi())}catch(e){return send(res,502,{error:'Kalshi unreachable from server: '+e.message})}}
    if(u.pathname==='/api/diag'){const H=g=>({bars:st.hist[g].c.length,src:st.hist[g].src,at:st.hist[g].at,err:st.hist[g].err});
      return send(res,200,{version:'2.1',mock:MOCK,uptime:Date.now()-st.started,active:active(),price:st.price,src:st.src,age:st.at?Date.now()-st.at:null,lat:st.lat,up:st.up,history:{m1:H(60),m5:H(300)},kalshi:{host:st.kalshi.host,at:st.kalshi.at,err:st.kalshi.err},errors:st.errors.slice(0,15),clients:clients.size})}
    send(res,404,{error:'not found'});
  }catch(e){err('http',e.message);send(res,500,{error:e.message})}
}).listen(PORT,()=>{console.log(`BTC 15-min predictor on http://localhost:${PORT}${MOCK?'  (MOCK DATA)':''}`);
  if(MOCK)startMock();else{startLive();fillHistory(300).catch(()=>{});fillHistory(60).catch(()=>{});setInterval(()=>{fillHistory(60).catch(()=>{});fillHistory(300).catch(()=>{})},5*60000)}});
