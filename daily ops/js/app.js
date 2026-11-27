/* ============================== storage ============================== */
const uid=p=>p+Date.now().toString(36)+Math.random().toString(36).slice(2,8);
const LS = "dailyops.v2";
const LS_META = "dailyops.meta.v1";
const LS_SESSION = "dailyops.session.v1";
const SCHEMA_VERSION = 3;
let DB=null, UID=null, ready=false;

/* ============================== session / routing ============================== */
/* Phase A: local session shell. Ready for Firebase Auth later without changing routes. */
const Session = {
  read(){ try{ return JSON.parse(localStorage.getItem(LS_SESSION)||"null"); }catch(e){ return null; } },
  write(s){ try{ localStorage.setItem(LS_SESSION, JSON.stringify(s)); }catch(e){} },
  clear(){ try{ localStorage.removeItem(LS_SESSION); }catch(e){} },
  isActive(){ const s=this.read(); return !!(s && s.entered); }
};
/* route: landing | login | signup | forgot | onboard | app */
let ROUTE = "landing";
let authMsg = "";
let onbStep = 0;
const ONB_TOTAL = 4;

function setRoute(r){
  ROUTE = r;
  if(r==="app") location.hash = "#/app";
  else if(r==="login") location.hash = "#/login";
  else if(r==="signup") location.hash = "#/signup";
  else if(r==="forgot") location.hash = "#/forgot";
  else if(r==="onboard") location.hash = "#/onboard";
  else location.hash = "#/";
  paintShell();
}
function routeFromHash(){
  const h=(location.hash||"#/").replace(/^#\/?/,"").split("?")[0];
  if(h==="app") return "app";
  if(h==="login") return "login";
  if(h==="signup") return "signup";
  if(h==="forgot") return "forgot";
  if(h==="onboard") return "onboard";
  return "landing";
}
function enterApp(){
  Session.write({ entered:true, at:Date.now(), mode:"local" });
  const needsOnboard = !(S.profile && S.profile.name && S.profile.onboarded);
  if(needsOnboard){ setRoute("onboard"); return; }
  setRoute("app");
}
function logoSvg(size){ return `<svg viewBox="8 8 48 48" width="${size||28}" height="${size||28}" aria-hidden="true"><path d="M19 8H28A24 24 0 0 1 28 56H19A7 7 0 0 1 12 49V15A7 7 0 0 1 19 8ZM23 16H28A16 16 0 0 1 28 48H23A3 3 0 0 1 20 45V19A3 3 0 0 1 23 16Z" fill="var(--logo-ink,#fff)" fill-rule="evenodd"/><path d="M26 24.5L37 32L26 39.5" fill="none" stroke="#D5FF40" stroke-width="5.6" stroke-linecap="round" stroke-linejoin="round"/></svg>`; }
/* Wordmark: "Daily" white + "Ops" brand lime — same lockup everywhere (sidebar, landing, auth, onboarding). */
function wordmark(){ return `<span class="wm">Daily<b>Ops</b></span>`; }
const lsRead = () => { try{ return JSON.parse(localStorage.getItem(LS)||"{}"); }catch(e){ return {}; } };
const metaRead = () => { try{ return JSON.parse(localStorage.getItem(LS_META)||"{}"); }catch(e){ return {}; } };
const metaWrite = o => { try{ localStorage.setItem(LS_META, JSON.stringify(o)); }catch(e){} };

/* Health/status of the persistence layer, surfaced in Setup and the save toast. */
const Health = {
  mode: "unknown",     // "cloud" | "local" | "degraded"
  lastError: null,
  lastSave: metaRead().lastSave || null,
  lastBackup: metaRead().lastBackup || null
};
function markSaved(){ Health.lastError=null; Health.lastSave=Date.now(); const m=metaRead(); m.lastSave=Health.lastSave; metaWrite(m); }
function markBackup(){ Health.lastBackup=Date.now(); const m=metaRead(); m.lastBackup=Health.lastBackup; metaWrite(m); }

/* ===== Local-first storage: IndexedDB primary, cloud as a queued, separate step ===== */
const IDBX = (() => {
  let dbp=null;
  const open = () => dbp || (dbp = new Promise((res,rej)=>{
    const r=indexedDB.open("dailyops",1);
    r.onupgradeneeded=()=>{ const d=r.result;
      d.createObjectStore("kv",{keyPath:"k"});
      d.createObjectStore("days",{keyPath:"date"});
      d.createObjectStore("tasks",{keyPath:"id"});
      d.createObjectStore("goals",{keyPath:"id"});
      d.createObjectStore("outbox",{keyPath:"seq",autoIncrement:true});
      d.createObjectStore("snapshots",{keyPath:"seq",autoIncrement:true}); };
    r.onsuccess=()=>res(r.result); r.onerror=()=>rej(r.error); r.onblocked=()=>rej(new Error("IndexedDB blocked"));
  }));
  /* Resolves only on tx.oncomplete, i.e. after the commit. */
  const tx = async (stores, mode, fn) => { const d=await open(); return new Promise((res,rej)=>{
    const t=d.transaction(stores,mode); let out; 
    try{ out=fn(t); }catch(e){ try{t.abort();}catch(_){} return rej(e); }
    t.oncomplete=()=>res(out&&out.result!==undefined?out.result:out); t.onerror=()=>rej(t.error); t.onabort=()=>rej(t.error||new Error("tx aborted")); }); };
  const getAll = (s) => tx([s],"readonly",t=>t.objectStore(s).getAll());
  return { open, tx, getAll };
})();

const Sync = { state:"local", lastCloud:null, pending:0, timer:null, busy:false };
async function outboxCount(){ try{ const a=await IDBX.getAll("outbox"); Sync.pending=a.length; return a.length; }catch(e){ return 0; } }
const stamp = o => { if(!o.createdAt) o.createdAt=Date.now(); o.updatedAt=Date.now(); o.version=(o.version||0)+1; return o; };
const newer = (a,b) => (a&&a.updatedAt||0) >= (b&&b.updatedAt||0);

async function localPut(storeName, rec, outboxOp){
  await IDBX.tx([storeName,"outbox"],"readwrite",t=>{
    t.objectStore(storeName).put(rec);
    if(DB&&UID) t.objectStore("outbox").add(Object.assign({ts:Date.now(),tries:0},outboxOp));
  });
  markSaved(); if(DB&&UID) drainOutbox();
  return { ok:true, mode:"local" };
}
async function drainOutbox(){
  if(!DB||!UID||Sync.busy) return;
  if(!navigator.onLine){ Sync.state="offline"; paintStorageStatus(); return; }
  Sync.busy=true;
  try{
    const ops=await IDBX.getAll("outbox");
    for(const op of ops){
      const base=DB.doc("data/users/"+UID+"/profile");
      try{
        if(op.kind==="profile") await base.set(op.data);
        else if(op.kind==="day"&&op.op!=="del") await base.collection("days").doc(op.key).set(op.data);
        else if(op.op==="del") await base.collection(op.kind+"s").doc(op.key).delete();
        else await base.collection(op.kind+"s").doc(op.key).set(op.data);
        await IDBX.tx(["outbox"],"readwrite",t=>t.objectStore("outbox").delete(op.seq));   // remove only after success
        Sync.lastCloud=Date.now();
      }catch(e){ Health.lastError=String(e&&e.message||e); Sync.state="waiting"; throw e; }
    }
    Sync.state="synced";
  }catch(e){ clearTimeout(Sync.timer); Sync.timer=setTimeout(drainOutbox,15000); }
  finally{ Sync.busy=false; await outboxCount(); paintStorageStatus(); }
}
window.addEventListener("online",()=>drainOutbox());
window.addEventListener("offline",()=>{ Sync.state="offline"; paintStorageStatus(); });

let SNAPS=[];
async function refreshSnaps(){ try{ SNAPS=(await IDBX.getAll("snapshots")).sort((a,b)=>b.at-a.at); }catch(e){} }
async function snapshotNow(reason){
  const data={ profile:S.profile, days:savedDays(), tasks:S.tasks, goals:S.goals };
  const json=JSON.stringify(data);
  await IDBX.tx(["snapshots"],"readwrite",t=>{
    const s=t.objectStore("snapshots"); s.add({ at:Date.now(), reason, data, size:json.length,
      counts:{days:Object.keys(data.days).length,tasks:S.tasks.length,goals:S.goals.length} });
    s.openCursor().onsuccess=e=>{}; });
  const all=(await IDBX.getAll("snapshots")).sort((a,b)=>a.at-b.at);
  if(all.length>15) await IDBX.tx(["snapshots"],"readwrite",t=>all.slice(0,all.length-15).forEach(x=>t.objectStore("snapshots").delete(x.seq)));
  await refreshSnaps(); markBackup();
}
/* Replace local data atomically (one transaction). Used by import and snapshot restore. */
async function replaceAll(d, prev){
  const cloud=!!(DB&&UID), now=Date.now();
  if(cloud){ Object.values(d.days).forEach(stamp); d.tasks.forEach(stamp); d.goals.forEach(stamp); }
  await IDBX.tx(["kv","days","tasks","goals","outbox"],"readwrite",t=>{
    ["days","tasks","goals"].forEach(n=>t.objectStore(n).clear());
    t.objectStore("kv").put({k:"profile",v:stamp(d.profile)});
    Object.values(d.days).forEach(x=>t.objectStore("days").put(x));
    d.tasks.forEach(x=>t.objectStore("tasks").put(x)); d.goals.forEach(x=>t.objectStore("goals").put(x));
    if(cloud){   /* make the replacement authoritative in the cloud too: push everything, delete what is gone, ignore older cloud copies */
      const ob=t.objectStore("outbox"); ob.clear();
      t.objectStore("kv").put({k:"epoch",v:now});
      ob.add({kind:"profile",data:d.profile,ts:now,tries:0});
      Object.keys(d.days).forEach(k=>ob.add({kind:"day",key:k,data:d.days[k],ts:now,tries:0}));
      d.tasks.forEach(x=>ob.add({kind:"task",key:x.id,data:x,ts:now,tries:0}));
      d.goals.forEach(x=>ob.add({kind:"goal",key:x.id,data:x,ts:now,tries:0}));
      if(prev){
        Object.keys(prev.days).filter(k=>!(k in d.days)).forEach(k=>ob.add({kind:"day",key:k,op:"del",ts:now}));
        prev.tasks.filter(x=>!d.tasks.some(y=>y.id===x.id)).forEach(x=>ob.add({kind:"task",key:x.id,op:"del",ts:now}));
        prev.goals.filter(x=>!d.goals.some(y=>y.id===x.id)).forEach(x=>ob.add({kind:"goal",key:x.id,op:"del",ts:now}));
      }
    }
  });
  const back=await loadLocal();   // verify what was actually written, by id
  const same=(a,b)=>JSON.stringify(a.slice().sort())===JSON.stringify(b.slice().sort());
  const ok = same(Object.keys(back.days),Object.keys(d.days)) && same(back.tasks.map(x=>x.id),d.tasks.map(x=>x.id)) && same(back.goals.map(x=>x.id),d.goals.map(x=>x.id));
  if(cloud) drainOutbox();
  return ok;
}
function validateBackup(data){
  if(!data||typeof data!=="object"||Array.isArray(data)) throw new Error("Not a Daily Ops backup");
  const days=data.days||{}, tasks=data.tasks||[], goals=data.goals||[];
  if(typeof days!=="object"||Array.isArray(days)||!Array.isArray(tasks)||!Array.isArray(goals)) throw new Error("Backup structure is invalid");
  if(!("profile" in data)&&!Object.keys(days).length&&!tasks.length&&!goals.length) throw new Error("Backup contains no data");
  if(Object.keys(days).some(k=>!isDateKey(k))) throw new Error("Backup has invalid dates");
  if(tasks.concat(goals).some(x=>!x||typeof x.id!=="string")) throw new Error("Backup has records without IDs");
  return true;
}
async function loadLocal(){
  const [kv,days,tasks,goals]=await Promise.all(["kv","days","tasks","goals"].map(s=>IDBX.getAll(s)));
  const p=kv.find(x=>x.k==="profile");
  const dm={}; days.forEach(d=>dm[d.date]=d);
  return { profile:p?p.v:null, days:dm, tasks, goals };
}
/* One-time migration from the old localStorage blob. The old blob is never deleted. */
async function migrateLegacy(){
  const seen=await IDBX.getAll("kv"); if(seen.some(x=>x.k==="migrated")) return;
  const raw=lsRead(); const has=raw.profile||Object.keys(raw.days||{}).length||(raw.tasks||[]).length||(raw.goals||[]).length;
  await IDBX.tx(["kv","days","tasks","goals"],"readwrite",t=>{
    if(has){ if(raw.profile) t.objectStore("kv").put({k:"profile",v:raw.profile});
      Object.keys(raw.days||{}).filter(isDateKey).forEach(k=>t.objectStore("days").put(normDay(raw.days[k],k)));
      cleanList(raw.tasks,sanitizeTask).forEach(x=>t.objectStore("tasks").put(x)); cleanList(raw.goals,sanitizeGoal).forEach(x=>t.objectStore("goals").put(x)); }
    t.objectStore("kv").put({k:"migrated",v:Date.now()}); });
}

const store = {
  async loadAll(){
    await migrateLegacy();
    const local=await loadLocal();
    Health.mode = DB&&UID ? "cloud" : "local";
    if(!(DB&&UID)) return local;
    /* Merge cloud into local: newest updatedAt wins per record; local-only or local-newer records are queued up. */
    try{
      const base=DB.doc("data/users/"+UID+"/profile"), pend=await IDBX.getAll("outbox");
      const queued=new Set(pend.map(o=>o.kind+":"+(o.key||"")));
      const epoch=((await IDBX.getAll("kv")).find(x=>x.k==="epoch")||{}).v||0;   // set by import/restore: older cloud copies are stale
      const stale=(kind,id,c)=>{ if((c.updatedAt||0)<epoch){ if(!queued.has(kind+":"+id)) IDBX.tx(["outbox"],"readwrite",t=>t.objectStore("outbox").add({kind,key:id,op:"del",ts:Date.now()})).catch(()=>{}); return true; } return false; };
      const s=await base.get(); const cp=s.exists?s.data():null;
      if(cp && (!local.profile || (newer(cp,local.profile)&&!queued.has("profile:")))) local.profile=cp;
      const dq=await base.collection("days").orderBy("date","desc").limit(3650).get();
      dq.docs.forEach(d=>{ const c=d.data(), l=local.days[d.id]; if(stale("day",d.id,c)) return;
        if((!l && !queued.has("day:"+d.id)) || (l && newer(c,l)&&!queued.has("day:"+d.id))) { local.days[d.id]=Object.assign({date:d.id},c); IDBX.tx(["days"],"readwrite",t=>t.objectStore("days").put(local.days[d.id])).catch(()=>{}); } });
      for(const [n,arr] of [["tasks",local.tasks],["goals",local.goals]]){
        const kind=n.slice(0,-1), q=await base.collection(n).limit(2000).get();
        q.docs.forEach(d=>{ const c=Object.assign({id:d.id},d.data()), i=arr.findIndex(x=>x.id===d.id);
          if(stale(kind,d.id,c)) return;
          if(i<0){ if(queued.has(kind+":"+d.id)) return;   // a queued op with no local copy = a delete not yet sent: do not resurrect
            arr.push(c); IDBX.tx([n],"readwrite",t=>t.objectStore(n).put(c)).catch(()=>{}); }
          else if(newer(c,arr[i])&&!queued.has(kind+":"+d.id)){ arr[i]=c; IDBX.tx([n],"readwrite",t=>t.objectStore(n).put(c)).catch(()=>{}); } });
      }
      Sync.state="synced"; Sync.lastCloud=Date.now();
    }catch(e){ Health.mode="degraded"; Health.lastError=String(e&&e.message||e); Sync.state="waiting"; }   // local data still loads
    return local;
  },
  saveProfile(p){ stamp(p); return localPut("kv",{k:"profile",v:p},{kind:"profile",data:p}); },
  saveDay(date,d){ d.date=date; stamp(d); return localPut("days",d,{kind:"day",key:date,data:d}); },
  saveTask(t){ stamp(t); return localPut("tasks",t,{kind:"task",key:t.id,data:t}); },
  saveGoal(g){ stamp(g); return localPut("goals",g,{kind:"goal",key:g.id,data:g}); },
  delTask(id){ return IDBX.tx(["tasks","outbox"],"readwrite",t=>{ t.objectStore("tasks").delete(id); if(DB&&UID) t.objectStore("outbox").add({kind:"task",key:id,op:"del",ts:Date.now()}); }).then(()=>{markSaved();drainOutbox();return{ok:true,mode:"local"};}); },
  delGoal(id){ return IDBX.tx(["goals","outbox"],"readwrite",t=>{ t.objectStore("goals").delete(id); if(DB&&UID) t.objectStore("outbox").add({kind:"goal",key:id,op:"del",ts:Date.now()}); }).then(()=>{markSaved();drainOutbox();return{ok:true,mode:"local"};}); }
};
/* Serialised, tracked fire-and-forget writes for tasks/goals: failures now surface in the status bar and retry. */
const saveTaskSafe=t=>S.tasks.includes(t)?store.saveTask(t):Promise.resolve({ok:true,skipped:true});
const saveGoalSafe=g=>S.goals.includes(g)?store.saveGoal(g):Promise.resolve({ok:true,skipped:true});
let taskChain=Promise.resolve();
function persist(fn){ setSaveStatus("saving"); taskChain=taskChain.then(fn).then(()=>setSaveStatus("saved"),e=>{ Health.lastError=String(e&&e.message||e); setSaveStatus("error"); setTimeout(()=>persist(fn),4000); }); return taskChain; }

function recoverySnapshot(reason){ snapshotNow(reason).catch(()=>{}); }
function recoveryList(){ return SNAPS; }
async function recoveryRestore(idx){
  const s=SNAPS[idx]; if(!s) return false;
  validateBackup(s.data);
  const prev={ profile:clone(S.profile), days:clone(S.days), tasks:clone(S.tasks), goals:clone(S.goals) };
  await snapshotNow("before-restore");
  const d={ profile:migrateProfile(s.data.profile||{}), days:{}, tasks:cleanList(s.data.tasks,sanitizeTask), goals:cleanList(s.data.goals,sanitizeGoal) };
  Object.keys(s.data.days||{}).forEach(k=>d.days[k]=normDay(s.data.days[k],k));
  let ok=false; try{ ok=await replaceAll(d,prev); }catch(_){}
  if(!ok){ try{ await replaceAll(prev,d); }catch(_){} }
  else { pendingDays=new Set(); dirtyProfile=false; clearTimeout(saveTimer); journalWrite(); }
  return ok;
}
function paintStorageStatus(){
  const el=document.getElementById("storageStatus"); if(!el) return;
  const loc = Health.lastError&&saveStatus==="error" ? "Save failed" : Health.lastSave ? "Saved on this device" : "Nothing saved yet";
  const cloud = !(DB&&UID) ? "Cloud off (local only)" : !navigator.onLine ? "Offline" : Sync.pending ? `Waiting to sync (${Sync.pending})` : Sync.lastCloud ? "Cloud synchronized" : "Cloud not synced yet";
  el.innerHTML=`<div class="kv"><span>This device</span><b>${loc}</b></div><div class="kv"><span>Cloud</span><b>${cloud}</b></div>`+
    `<div class="kv"><span>Last cloud sync</span><b>${Sync.lastCloud?new Date(Sync.lastCloud).toLocaleString():"—"}</b></div>`;
}

/* ============================== constants ============================== */
const ICON = {
  sun:'<circle cx="12" cy="12" r="4"/><path d="M12 2.5v2M12 19.5v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2.5 12h2M19.5 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>',
  moon:'<path d="M20 14.2A8 8 0 0 1 9.8 4 8 8 0 1 0 20 14.2z"/>',
  mood:'<circle cx="12" cy="12" r="9"/><path d="M8.5 14.2c.9 1.2 2 1.8 3.5 1.8s2.6-.6 3.5-1.8"/><path d="M9 9.6h.01M15 9.6h.01"/>',
  mind:'<path d="M3 19.5 9.5 8l4 6.5L16 11l5 8.5z"/>',
  tasks:'<rect x="4" y="4" width="16" height="16" rx="4"/><path d="m8.5 12.2 2.4 2.4 4.6-5"/>',
  plan:'<rect x="3.5" y="5" width="17" height="15.5" rx="3"/><path d="M3.5 10h17M8 3v4M16 3v4"/>',
  chart:'<path d="M5 20v-8M12 20V5M19 20v-5"/>',
  sliders:'<path d="M4 7h9M17 7h3M4 17h3M11 17h9"/><circle cx="15" cy="7" r="2"/><circle cx="9" cy="17" r="2"/>',
  more:'<circle cx="5" cy="12" r="1.3"/><circle cx="12" cy="12" r="1.3"/><circle cx="19" cy="12" r="1.3"/>',
  star:'<path d="m12 3.5 2.6 5.4 5.9.8-4.3 4.1 1 5.9L12 16.9l-5.2 2.8 1-5.9L3.5 9.7l5.9-.8z"/>',
  check:'<path d="m5 12.5 4.5 4.5L19 7.5"/>',
  chev:'<path d="m9 6 6 6-6 6"/>',
  x:'<path d="M6 6l12 12M18 6 6 18"/>'
};
const svg = (k,cls) => `<svg viewBox="0 0 24 24" aria-hidden="true"${cls?` class="${cls}"`:""}>${ICON[k]}</svg>`;

const NAV = [
  {id:"today", label:"Today", icon:"sun"},
  {id:"sleep", label:"Sleep", icon:"moon"},
  {id:"mood", label:"Mood", icon:"mood"},
  {id:"mind", label:"Mind", icon:"mind"},
  {id:"tasks", label:"Tasks", icon:"tasks"},
  {id:"plan", label:"Plan", icon:"plan"},
  {id:"insights", label:"Insights", icon:"chart"},
  {id:"setup", label:"Setup", icon:"sliders"}
];
const MOBILE_MAIN = ["today","sleep","mood","mind","tasks"];

const DOWS = ["mon","tue","wed","thu","fri","sat","sun"];
const DOW_LABEL = {mon:"Mon",tue:"Tue",wed:"Wed",thu:"Thu",fri:"Fri",sat:"Sat",sun:"Sun"};
const TAGCOL = {anchor:"var(--gold)",deep:"#C9A7F5",college:"#7FB6F5",study:"#7FB6F5",body:"#F2A47A",life:"#9FD98A",mind:"var(--mind)",sleep:"var(--sleep)"};

const L_MOOD=["Low","Off","Okay","Good","Great"], L_ENERGY=["Drained","Low","Steady","Good","Charged"], L_STRESS=["Calm","Mild","Some","High","Maxed"], L_SLEEPQ=["Poor","Restless","Fair","Good","Deep"];
const FEELINGS=["Calm","Focused","Motivated","Grateful","Proud","Anxious","Overwhelmed","Restless","Low","Irritable","Lonely","Bored"];
const HARD_IDEAS=["Cold shower","Start the task I'm avoiding","One more set","Ask the question","Hard conversation","Walk instead of scroll"];

function defaultWeekday(collegeTime){
  return [
    {t:"06:30",what:"Wake, water, sunlight",tag:"anchor"},
    {t:"07:00",what:"Move — gym or run",tag:"body"},
    {t:"07:45",what:"Deep work block (hardest subject)",tag:"deep"},
    {t:collegeTime,what:"College",tag:"college"},
    {t:"16:30",what:"Assignments / revision",tag:"study"},
    {t:"18:30",what:"Free — people, hobby, nothing",tag:"life"},
    {t:"21:30",what:"Revise the day's classes",tag:"study"},
    {t:"22:30",what:"Screens off, plan tomorrow",tag:"anchor"},
    {t:"23:00",what:"Sleep",tag:"anchor"}
  ];
}
const DEFAULT_PROFILE = {
  name:"",
  creed:"I do hard things on purpose.",
  weekFocus:"",
  compulsory: ["Out of bed within 10 min of alarm","No phone for the first 30 minutes","One deep work block, phone in another room","Wrote tomorrow's top 3 before bed"],
  notToDo: ["Doomscrolling before noon","Skipping breakfast","Checking phone in bed at night"],
  windDown: ["Screens off 30 minutes before bed","No caffeine after 3 pm","Room dark, cool and quiet","Phone charging away from the bed"],
  drains: [
    { name:"Doomscrolling", unit:"hrs", step:0.5, cap:1 },
    { name:"Junk food / fizzy drinks", unit:"times", step:1, cap:1 },
    { name:"Classes skipped", unit:"", step:1, cap:0 }
  ],
  targets: { sleep:7.5, deep:3, study:2, move:40, still:10, water:8 },
  routine: {
    mon: defaultWeekday("09:00"), tue: defaultWeekday("09:00"), wed: defaultWeekday("09:00"),
    thu: defaultWeekday("09:00"), fri: defaultWeekday("09:00"),
    sat: [
      {t:"08:00",what:"Wake, slower morning",tag:"anchor"},
      {t:"09:00",what:"Move",tag:"body"},
      {t:"10:30",what:"Catch-up study / assignments",tag:"study"},
      {t:"14:00",what:"Free",tag:"life"},
      {t:"23:00",what:"Sleep",tag:"anchor"}
    ],
    sun: [
      {t:"08:30",what:"Wake, rest",tag:"anchor"},
      {t:"10:00",what:"Weekly review — check Insights, pick one thing to change",tag:"study"},
      {t:"12:00",what:"Free",tag:"life"},
      {t:"20:00",what:"Plan the week, set out clothes/bag",tag:"anchor"},
      {t:"23:00",what:"Sleep",tag:"anchor"}
    ]
  },
  trying: [],
  notifications: {
    dailyLog:{on:false,time:"20:30"}, deepWork:{on:false,time:"09:00"},
    nightReview:{on:false,time:"22:00"}, routine:{on:false,time:"08:00"}
  },
  onboarded: false,
  email: "",
  schemaVersion: SCHEMA_VERSION
};

const HACKS = [
  { h:"Decide the night before", c:"Discipline", p:"Write tomorrow's three most important things before you sleep. Not ten. Three.", w:"Deciding in the moment is where most willpower leaks." },
  { h:"Two-minute start", c:"Discipline", p:"When you don't want to begin, commit to two minutes and give yourself permission to stop after.", w:"Starting is the hard part; stopping usually feels worse than continuing." },
  { h:"Phone in another room", c:"Focus", p:"Not face down, not in your bag — a different room, for one deep work block.", w:"A visible phone costs attention even untouched." },
  { h:"Never skip twice", c:"Discipline", p:"Missing one session is noise. Missing two in a row is how a habit dies.", w:"Turns perfectionism into a rule you can keep on a bad week." },
  { h:"Sunlight in the first hour", c:"Recovery", p:"Ten minutes outside soon after waking, walking not scrolling.", w:"Cheapest fix for a wrecked sleep cycle, which is upstream of everything else." },
  { h:"One anchor habit", c:"Discipline", p:"Pick a single daily non-negotiable, usually a fixed wake time, and guard it above all others.", w:"One kept promise builds the self-trust the rest need." },
  { h:"Close the loop out loud", c:"Focus", p:"After studying, write two lines on what you understood and what's still fuzzy.", w:"Shows you what you actually learned, not what felt familiar." },
  { h:"Protect one unproductive thing", c:"Recovery", p:"Friends, a sport, a walk with no phone — put it in the routine like it counts.", w:"Burnout usually starts by cutting this first." },
  { h:"Batch the small stuff", c:"Focus", p:"One window a day for messages, forms, admin. Outside that window, it waits.", w:"Small tasks scattered through the day fragment your long stretches." },
  { h:"Name the drain", c:"Discipline", p:"When you lose an evening, write exactly what took it. No judgement, just the name.", w:"A specific, repeated name is something you can design around." },
  { h:"Work in one honest block", c:"Focus", p:"45–90 minutes, one task, a timer running, then a real break away from screens.", w:"Long unbroken attention is rarer and more valuable than more total hours." },
  { h:"Review weekly, not daily", c:"Discipline", p:"Every Sunday, look at Insights and pick exactly one thing to change.", w:"Daily judgement makes you anxious; weekly judgement makes you accurate." },
  { h:"Do one thing you don't want to", c:"Resilience", p:"Pick a small, safe discomfort every day: a cold rinse, the hard call, one more set.", w:"Toughness is built from small, chosen discomfort — not from waiting for motivation." },
  { h:"Sort what you control", c:"Resilience", p:"Draw two columns: in my control, not in my control. Act only on the first.", w:"Energy spent on the second column is pure loss." },
  { h:"Talk to yourself like a coach", c:"Self-talk", p:"Swap \"I'm so bad at this\" for \"This is hard, and I'm still learning it.\"", w:"Harsh self-criticism drains the effort you need; calm, specific feedback builds it." },
  { h:"Make if–then plans", c:"Discipline", p:"Decide ahead: \"If I feel like scrolling, then I stand up and drink water.\"", w:"A prepared response beats willpower in the moment." },
  { h:"Name the feeling, then choose", c:"Self-talk", p:"Put the emotion in one word — anxious, bored, angry — before you react.", w:"Naming a feeling loosens its grip so you can pick your response." },
  { h:"Treat setbacks as data", c:"Resilience", p:"After a bad day: what happened, and what is the smallest fix? No verdict on yourself.", w:"People who recover fast ask what to change, not what it says about them." },
  { h:"Breathe out longer than in", c:"Recovery", p:"Four seconds in, six out, five rounds — before a test, a presentation or an argument.", w:"A long exhale settles the body's alarm so your head can work." },
  { h:"Guard your wake time", c:"Recovery", p:"A fixed wake time beats an early bedtime you can't keep.", w:"Every part of mental strength is weaker on poor sleep." }
];
const HCATS = ["All","Discipline","Resilience","Focus","Self-talk","Recovery"];

/* ============================== state ============================== */
const DAYDEF = { sleep:0, deep:0, study:0, move:0, still:0, water:0, mood:0, energy:0, stress:0, sleepQ:0, bed:"", wake:"",
  compulsory:{}, notToDo:{}, drains:{}, windDown:{}, tags:[], win:"", drainNote:"", moodNote:"",
  hard:"", ifthen:"", hardDone:false, rvControl:"", rvProud:"", rvChange:"", grat:"", thoughts:[] };
const clone = o => JSON.parse(JSON.stringify(o));
let S = { profile:null, days:{}, tasks:[], goals:[], tab:"today", ptab:"routine", tfilter:"all", pcat:"All", pAll:false,
  dow:"mon", calMonth:new Date(), calSel:null, selDate:null, irange:"14" };

const pad2 = n => String(n).padStart(2,"0");
const keyOf = d => d.getFullYear()+"-"+pad2(d.getMonth()+1)+"-"+pad2(d.getDate());
const todayKey = () => keyOf(new Date());
const keyOffset = n => { const d=new Date(); d.setDate(d.getDate()-n); return keyOf(d); };
function blankDay(k){ return Object.assign(clone(DAYDEF), { date:k||todayKey() }); }
const isDateKey = k => typeof k==="string" && /^\d{4}-\d{2}-\d{2}$/.test(k) && (()=>{ const d=new Date(k+"T00:00:00"); return !isNaN(d) && keyOf(d)===k; })();
const num = (v,def=0,min=-Infinity,max=Infinity) => { const n=typeof v==="number"?v:(typeof v==="string"&&v.trim()!==""?Number(v):NaN); return Number.isFinite(n)?Math.min(max,Math.max(min,n)):def; };
const str = (v,max=2000) => (typeof v==="string"?v:(v==null||typeof v==="object"?"":String(v))).slice(0,max);
const normT = t => { const m=/^(\d{1,2}):(\d{2})$/.exec(typeof t==="string"?t:""); return m&&+m[1]<24&&+m[2]<60?pad2(+m[1])+":"+m[2]:""; };
const strList = (v,max=200) => Array.isArray(v)? Array.from(new Set(v.filter(x=>typeof x==="string"&&x.trim()).map(x=>x.slice(0,max)))) : [];
const isObj = v => !!v && typeof v==="object" && !Array.isArray(v);
const boolMap = v => { const o={}; if(isObj(v)) Object.keys(v).forEach(k=>{ o[k]=!!v[k]; }); return o; };
const numMap = v => { const o={}; if(isObj(v)) Object.keys(v).forEach(k=>{ o[k]=num(v[k],0,0,999); }); return o; };
const safeId = (v,prefix) => (typeof v==="string" && /^[A-Za-z0-9_.-]{1,64}$/.test(v)) ? v : uid(prefix);
const DAY_MAX={sleep:24,deep:24,study:24,move:1440,still:1440,water:99};
/* Coerces every field to its expected type but keeps unknown fields: nothing the user stored is dropped. */
function normDay(d,k){
  const src=isObj(d)?d:{};
  const out=Object.assign(blankDay(k), src, {date:k});
  Object.keys(DAY_MAX).forEach(f=>{ out[f]=num(src[f],0,0,DAY_MAX[f]); });
  ["mood","energy","stress","sleepQ"].forEach(f=>{ out[f]=Math.round(num(src[f],0,0,5)); });
  out.bed=normT(src.bed); out.wake=normT(src.wake);
  out.compulsory=boolMap(isObj(src.compulsory)?src.compulsory:src.habits);   // oldest schema called them "habits"
  out.notToDo=boolMap(src.notToDo); out.windDown=boolMap(src.windDown); out.drains=numMap(src.drains);
  out.tags=strList(src.tags,40);
  ["win","drainNote","moodNote","hard","ifthen","rvControl","rvProud","rvChange","grat"].forEach(f=>{ out[f]=str(src[f]); });
  out.hardDone=!!src.hardDone;
  out.thoughts=(Array.isArray(src.thoughts)?src.thoughts:[]).filter(isObj).map(x=>({id:safeId(x.id,"r"),s:str(x.s,300),t:str(x.t,300),b:str(x.b,300)}));
  return out;
}
function sanitizeTask(t){
  const s=isObj(t)?t:{}, out=Object.assign({},s);
  out.id=safeId(s.id,"t"); out.title=str(s.title,300)||"(untitled)";
  out.type=s.type==="personal"?"personal":"college";
  out.done=!!s.done; out.focus=!!s.focus; out.subject=str(s.subject,100); out.est=num(s.est,0,0,999);
  out.due=isDateKey(s.due)?s.due:""; out.doneAt=isDateKey(s.doneAt)?s.doneAt:""; out.dueTime=normT(s.dueTime);
  return out;
}
function sanitizeGoal(g){
  const s=isObj(g)?g:{}, out=Object.assign({},s);
  out.id=safeId(s.id,"g"); out.title=str(s.title,300)||"(untitled goal)";
  out.target=isDateKey(s.target)?s.target:(isDateKey(s.start)?s.start:todayKey());
  out.start=isDateKey(s.start)?s.start:out.target; if(out.start>out.target) out.start=out.target;
  out.notes=str(s.notes,1000); out.done=!!s.done;
  return out;
}
/* Sanitise a list and keep duplicates apart: a repeated id gets a fresh one instead of overwriting its twin. */
function cleanList(list,fn){ const seen=new Set(), out=[]; (Array.isArray(list)?list:[]).forEach(x=>{ const r=fn(x); while(seen.has(r.id)) r.id=uid(r.id.slice(0,1)); seen.add(r.id); out.push(r); }); return out; }
function savedDays(){ const o={}; Object.keys(S.days).forEach(k=>{ const d=S.days[k]; if(d&&(d.updatedAt||isLogged(d))) o[k]=d; }); return o; }
function day(k){ return S.days[k]||null; }
function today(){ const k=todayKey(); if(!S.days[k]) S.days[k]=blankDay(k); return S.days[k]; }
/* Selected-date editing (backfill): every daily-log tab reads/writes selDay() instead
   of today() so browsing to another date never touches today's record. */
function isSelToday(){ return S.selDate===todayKey(); }
function selDay(){ const k=S.selDate||todayKey(); if(!S.days[k]) S.days[k]=blankDay(k); return S.days[k]; }
function setSelDate(k){ k=(!isDateKey(k)||k>todayKey())?todayKey():k; S.selDate=k; S.calSel=k; }
let LAST_TODAY=todayKey();
/* App left open past midnight: move a 'today' view to the new day, but never re-render under someone typing. */
function rollDay(){
  const t=todayKey(); if(t===LAST_TODAY) return;
  if(!ready){ LAST_TODAY=t; return; }
  const a=document.activeElement; if(a&&/^(INPUT|TEXTAREA|SELECT)$/.test(a.tagName)&&a.id!=="selDatePick") return;
  const wasToday=S.selDate===LAST_TODAY; LAST_TODAY=t;
  if(!S.days[t]) S.days[t]=blankDay(t);
  if(wasToday) setSelDate(t);
  const mw=$("#modalwrap"); if(ROUTE==="app"&&(!mw||mw.hidden)) render();
}
setInterval(rollDay,30000);
document.addEventListener("visibilitychange",()=>{ if(document.visibilityState==="visible") rollDay(); });
window.addEventListener("focus",rollDay); window.addEventListener("pageshow",rollDay);
function dowOfKey(k){ const n=new Date(k+"T00:00:00").getDay(); return DOWS[n===0?6:n-1]; }
function currentDow(){ const n=new Date().getDay(); return DOWS[n===0?6:n-1]; }
S.dow = currentDow();
S.selDate = todayKey();

const $ = sel => document.querySelector(sel);
const esc = s => String(s==null?"":s).replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const r1 = n => Math.round(n*10)/10;
const toMin = s => { if(!s||s.indexOf(":")<0) return null; const [h,m]=s.split(":").map(Number); return h*60+m; };
const fmtTime = m => { m=((Math.round(m)%1440)+1440)%1440; return pad2(Math.floor(m/60))+":"+pad2(m%60); };
function sleepHours(bed,wake){ const b=toMin(bed), w=toMin(wake); if(b==null||w==null) return null; let diff=w-b; if(diff===0) return null; if(diff<0) diff+=1440; return r1(diff/60); }
function daysBetween(a,b){ return Math.round((new Date(b+"T00:00:00")-new Date(a+"T00:00:00"))/86400000); }
function lastDays(n,pred){ const out=[]; for(let i=0;i<n;i++){ const d=day(keyOffset(i)); if(d&&isLogged(d)&&(!pred||pred(d))) out.push(d); } return out; }
const avgOf = (ds,f) => ds.length? ds.reduce((a,d)=>a+f(d),0)/ds.length : null;

/* ============================== scoring ============================== */
function scoreOf(d, prof){
  if (!d) return 0;
  const t = prof.targets, cap=(v,m)=>Math.max(0,Math.min(1, m? v/m:0));
  let s=0;
  s += cap(d.sleep,t.sleep)*14;
  s += cap(d.deep,t.deep)*18;
  s += cap(d.study,t.study)*12;
  s += cap(d.move,t.move)*10;
  s += cap(d.still,t.still)*6;
  const cs = prof.compulsory.length ? prof.compulsory.filter(h=>d.compulsory[h]).length/prof.compulsory.length : 0;
  s += cs*25;
  const ns = prof.notToDo.length ? prof.notToDo.filter(h=>d.notToDo[h]).length/prof.notToDo.length : 0;
  s += ns*15;
  let pen=0;
  prof.drains.forEach(dr=>{ const v=d.drains[dr.name]||0; const over=Math.max(0, v-(dr.cap||0)); if(over>0) pen += Math.min(5, over*(dr.step>=1?2.5:3)); });
  return Math.max(0, Math.round(s - Math.min(18,pen)));
}
function sleepScoreOf(d,p){
  if(!d||!(d.sleep>0)) return 0;
  const ratio=Math.min(1,d.sleep/(p.targets.sleep||8));
  let s=ratio*60;
  s+=(d.sleepQ? d.sleepQ/5 : ratio)*25;
  const wl=p.windDown||[];
  s+=(wl.length? wl.filter(w=>d.windDown&&d.windDown[w]).length/wl.length : ratio)*15;
  return Math.round(s);
}
function mindScoreOf(d,p){
  if(!d) return 0;
  const tg=p.targets.still||10;
  let s=Math.min(1,(d.still||0)/tg)*25;
  s+= d.hardDone?30:((d.hard||"").trim()?8:0);
  s+= (d.ifthen||"").trim()?10:0;
  s+= [d.rvControl,d.rvProud,d.rvChange].filter(x=>(x||"").trim()).length/3*25;
  s+= (d.grat||"").trim()?10:0;
  return Math.round(s);
}
function isLogged(d){
  if(!d) return false;
  return !!(d.sleep||d.deep||d.study||d.move||d.still||d.water||d.mood||d.energy||d.stress||d.sleepQ||d.bed||d.wake||
    Object.values(d.compulsory||{}).some(Boolean)||Object.values(d.notToDo||{}).some(Boolean)||Object.values(d.windDown||{}).some(Boolean)||
    (d.tags&&d.tags.length)||d.win||d.moodNote||d.hard||d.hardDone||d.ifthen||d.rvControl||d.rvProud||d.rvChange||d.grat||d.drainNote||Object.values(d.drains||{}).some(Boolean)||(d.thoughts&&d.thoughts.length));
}
/* Ten simple yes/no areas used only to show "3/10 areas logged" — not a score. */
function dayAreas(d){
  if(!d) return new Array(10).fill(false);
  return [ d.sleep>0, d.mood>0, d.energy>0, d.stress>0, d.deep>0, d.study>0, d.move>0, d.still>0,
    !!(d.hard||"").trim(), !!(((d.rvControl||"")+(d.rvProud||"")+(d.rvChange||"")).trim()) ];
}
function dayStatus(d){
  const areas=dayAreas(d), n=areas.filter(Boolean).length, total=areas.length;
  const status = n===0?"Not started":n===total?"Logged":"In progress";
  return { status, n, total };
}
function verdictFor(sc,d){
  if(!isLogged(d)) return ["A clean slate.","Start with the next step below. A minute of honest logging beats a perfect plan."];
  if(sc>=80) return ["Strong day.","Note what made it work — that's the part worth repeating."];
  if(sc>=60) return ["Solid day.","Most of the important things happened. This is the level that compounds."];
  if(sc>=35) return ["Partial day.","Something got through. Pick one block to protect tomorrow."];
  return ["Light day.","It happens and it isn't a verdict on you. Log it and show up tomorrow."];
}
const scoreColor = sc => sc>=60?"var(--good)":sc>=35?"var(--warn)":"var(--bad)";

function computeStats(forDay){
  const t=forDay||today(), p=S.profile;
  let logStreak=0, goodStreak=0, hardStreak=0, sum=0, n=0;
  for(let i=0;i<3650;i++){ const dd=day(keyOffset(i)); if(i===0 && !isLogged(dd)) continue; if(isLogged(dd)) logStreak++; else break; }
  for(let i=0;i<3650;i++){ const dd=day(keyOffset(i)); if(i===0 && !isLogged(dd)) continue; if(dd && scoreOf(dd,p)>=60) goodStreak++; else break; }
  for(let i=0;i<3650;i++){ const dd=day(keyOffset(i)); if(i===0 && !(dd&&dd.hardDone)) continue; if(dd&&dd.hardDone) hardStreak++; else break; }
  for(let i=0;i<7;i++){ const dd=day(keyOffset(i)); if(isLogged(dd)){ sum+=scoreOf(dd,p); n++; } }
  return { sc:scoreOf(t,p), ss:sleepScoreOf(t,p), ms:mindScoreOf(t,p), logStreak, goodStreak, hardStreak, avg7:n?Math.round(sum/n):null };
}

/* ============================== persistence ============================== */
/* Save queue: edits touch(key) mark a date dirty; a debounced flush persists every
   dirty date + the profile. Flushes never overlap (a flush in-flight sets flushAgain
   instead of racing a second call), so a slower network response can never land after
   a newer one and clobber it with stale data. */
let saveTimer=null, pendingDays=new Set(), dirtyProfile=false, flushing=false, flushAgain=false;
let saveStatus="idle"; // idle | saving | saved | error | offline
function setSaveStatus(s){
  saveStatus=s;
  const bar=$("#savebar"); if(!bar) return;
  const txt = s==="saving"?"Saving…" : s==="saved"?"Saved on this device" : s==="error"?"Couldn't save your latest change" : s==="offline"?"Offline":"";
  if(!txt){ bar.classList.remove("show"); return; }
  bar.textContent=txt; bar.classList.add("show");
  if(s==="saved") setTimeout(()=>{ if(saveStatus==="saved") bar.classList.remove("show"); },1100);
  paintStorageStatus(); paintBanner();
}
const LS_PENDING="dailyops.pending.v1";
let inflightDays=new Set(), inflightProfile=false;
/* Synchronous safety net: IndexedDB writes started while a page is unloading may never commit, localStorage writes do. */
function journalWrite(){
  try{
    const days=new Set([...pendingDays,...inflightDays]);
    if(!days.size && !dirtyProfile && !inflightProfile){ localStorage.removeItem(LS_PENDING); return; }
    const o={at:Date.now(),days:{},profile:null};
    days.forEach(k=>{ if(S.days[k]) o.days[k]=S.days[k]; });
    if(dirtyProfile||inflightProfile) o.profile=S.profile;
    localStorage.setItem(LS_PENDING,JSON.stringify(o));
  }catch(e){}
}
function applyJournal(){
  let j=null; try{ j=JSON.parse(localStorage.getItem(LS_PENDING)||"null"); }catch(e){}
  if(!isObj(j)) return;
  try{
    Object.keys(isObj(j.days)?j.days:{}).filter(isDateKey).forEach(k=>{ const cur=S.days[k];
      if(!cur || (j.at||0)>(cur.updatedAt||0)){ S.days[k]=normDay(j.days[k],k); pendingDays.add(k); } });
    if(isObj(j.profile) && (j.at||0)>(S.profile.updatedAt||0)){ S.profile=migrateProfile(j.profile); dirtyProfile=true; }
  }catch(e){}
}
function paintBanner(){
  const el=document.getElementById("storageBanner"); if(!el) return;
  const bad=(saveStatus==="error"||Health.bootFailed)&&ROUTE==="app";
  if(!bad){ el.hidden=true; return; }
  el.innerHTML=`<span style="flex:1">${Health.bootFailed?"Your saved data couldn’t be read, so you’re seeing the last copy this browser kept.":"Your latest changes aren’t being saved on this device."} Export a backup before you continue.</span><button class="btn sm" data-banner-export>Export backup</button>`;
  el.hidden=false;
}
let toastTimer=null;
function showToast(msg,ms){ const bar=$("#savebar"); if(!bar) return; bar.textContent=msg; bar.classList.add("show"); clearTimeout(toastTimer); toastTimer=setTimeout(()=>{ if(saveStatus!=="saving") bar.classList.remove("show"); },ms||6000); }
function touch(what,key){
  if(what==="day") pendingDays.add(key||S.selDate); else dirtyProfile=true;
  clearTimeout(saveTimer); saveTimer=setTimeout(scheduleFlush,650);
}
function scheduleFlush(){ if(flushing){ flushAgain=true; return; } flush(); }
async function flush(){
  if(!ready) return;
  if(!pendingDays.size && !dirtyProfile) return;
  if(flushing){ flushAgain=true; return; }
  flushing=true; setSaveStatus("saving");
  const days=Array.from(pendingDays); pendingDays=new Set();
  const doProfile=dirtyProfile; dirtyProfile=false;
  inflightDays=new Set(days); inflightProfile=doProfile;
  let allOk=true;
  try{
    const jobs=[];
    days.forEach(k=>{ if(S.days[k]) jobs.push(store.saveDay(k, S.days[k])); });
    if(doProfile) jobs.push(store.saveProfile(S.profile));
    const results=await Promise.all(jobs);
    results.forEach(r=>{ if(!r||!r.ok) allOk=false; });
  }catch(e){ allOk=false; Health.lastError=String(e&&e.message||e); }
  finally{
    flushing=false; inflightDays=new Set(); inflightProfile=false;
    if(!allOk){ days.forEach(k=>pendingDays.add(k)); if(doProfile) dirtyProfile=true; clearTimeout(saveTimer); saveTimer=setTimeout(scheduleFlush,3000); }
    journalWrite();
    try{ setSaveStatus(allOk?"saved":"error"); }catch(e){}
    if(flushAgain){ flushAgain=false; clearTimeout(saveTimer); saveTimer=setTimeout(scheduleFlush,100); }
  }
}
/* Never leave edits waiting on the debounce timer when the page is hidden, blurred or closed. */
function flushNow(){ clearTimeout(saveTimer); journalWrite(); if(pendingDays.size||dirtyProfile) flush(); }
document.addEventListener("visibilitychange",()=>{ if(document.visibilityState==="hidden") flushNow(); });
window.addEventListener("pagehide",flushNow);
window.addEventListener("beforeunload",flushNow);
document.addEventListener("focusout",e=>{ if(e.target&&e.target.matches&&e.target.matches("[data-field],[data-pfield],input,textarea")) flushNow(); });

/* ============================== shared UI ============================== */
const RINGS = { rDay:78, rSleep:62, rMind:46 };
function setRing(id,pct){
  const el=document.getElementById(id); if(!el) return;
  const C=2*Math.PI*RINGS[id], v=Math.max(0,Math.min(100,pct));
  el.style.strokeDasharray=C; el.style.strokeDashoffset=C*(1-v/100); el.style.opacity=v>0?1:0;
}
function setText(id,v){ const e=document.getElementById(id); if(e) e.textContent=v; }

/* ============================== reusable confirm modal ============================== */
/* One dialog used for every destructive action instead of duplicating modal markup —
   cancel is the safe default, ESC/backdrop close it, focus moves in and is trapped. */
let modalResolve=null, modalLastFocus=null;
function openModal({title,body,confirmLabel="Delete",cancelLabel="Cancel",danger=true}){
  return new Promise(resolve=>{
    modalResolve=resolve; modalLastFocus=document.activeElement;
    const wrap=$("#modalwrap"), card=$("#modalcard");
    card.innerHTML=`<h3 id="modalTitle">${esc(title)}</h3><p>${esc(body)}</p>
      <div class="row"><button class="btn sec" id="modalCancel" type="button">${esc(cancelLabel)}</button><button class="btn ${danger?"danger":""}" id="modalConfirm" type="button">${esc(confirmLabel)}</button></div>`;
    wrap.hidden=false;
    setTimeout(()=>{ const c=$("#modalCancel"); if(c) c.focus(); },10);
  });
}
function closeModal(result){
  const wrap=$("#modalwrap"); if(!wrap||wrap.hidden) return;
  wrap.hidden=true;
  if(modalLastFocus&&modalLastFocus.focus) try{ modalLastFocus.focus(); }catch(e){}
  if(modalResolve){ const r=modalResolve; modalResolve=null; r(!!result); }
}
function confirmDelete(title,body){
  return openModal({ title, body: body||"This action cannot be undone.", confirmLabel:"Delete", cancelLabel:"Cancel", danger:true });
}
document.addEventListener("click", e=>{
  if(e.target.id==="modalwrap"){ closeModal(false); return; }
  if(e.target.id==="modalConfirm"){ closeModal(true); return; }
  if(e.target.id==="modalCancel"){ closeModal(false); return; }
});

function renderHeader(){
  // Hero rings/verdict reflect whichever date is selected; the sidebar always reflects
  // real "today" so it stays a stable ambient status regardless of what's being edited.
  const t=selDay(), st=computeStats(t);
  setRing("rDay",st.sc); setRing("rSleep",st.ss); setRing("rMind",st.ms);
  setText("dNum",st.sc); setText("lDay",st.sc); setText("lSleep",st.ss); setText("lMind",st.ms);
  const [v,vs]=verdictFor(st.sc,t); setText("verdict",v); setText("verdictSub",vs);
  setText("stkLog",st.logStreak); setText("stkGood",st.goodStreak); setText("stkHard",st.hardStreak); setText("stk7",st.avg7==null?"—":st.avg7);
  const r=$("#rings"); if(r) r.setAttribute("aria-label",`Day score ${st.sc}, sleep score ${st.ss}, mind score ${st.ms}`);
  const rt=computeStats(today());
  setText("sDay",rt.sc); setText("sSleep",rt.ss); setText("sMind",rt.ms);
  const dstat=dayStatus(t); const dp=$("#dayStatusPill");
  if(dp){ dp.className="statuspill"+(dstat.status==="Logged"?" full":dstat.status==="In progress"?" part":""); dp.innerHTML=`<i></i>${dstat.status} · ${dstat.n}/${dstat.total} areas`; }
}

function secOf(tab){ return tab==="more"?"setup":tab; }
function renderNav(){
  const st=computeStats();
  $("#side").innerHTML = `<div class="brand" style="display:flex;align-items:center;gap:10px">${logoSvg(30)}${wordmark()}</div>
    <nav class="sidenav">${NAV.map(n=>`<button class="navbtn" data-go="${n.id}" ${S.tab===n.id?'aria-current="page"':""}>${svg(n.icon)}${n.label}</button>`).join("")}</nav>
    <div class="sidestats" aria-label="Today's scores">
      <div><span><i style="background:var(--gold)"></i>Day</span><b id="sDay">${st.sc}</b></div>
      <div><span><i style="background:var(--sleep)"></i>Sleep</span><b id="sSleep">${st.ss}</b></div>
      <div><span><i style="background:var(--mind)"></i>Mind</span><b id="sMind">${st.ms}</b></div>
    </div>`;
  const moreOn = ["plan","insights","setup","more"].includes(S.tab);
  $("#bnav").innerHTML = MOBILE_MAIN.map(id=>{ const n=NAV.find(x=>x.id===id); return `<button data-go="${id}" ${S.tab===id?'aria-current="page"':""}>${svg(n.icon)}<span>${n.label}</span></button>`; }).join("")
    + `<button data-go="more" ${moreOn?'aria-current="page"':""}>${svg("more")}<span>More</span></button>`;
  document.body.dataset.sec = secOf(S.tab);
}

function pageHead(title,lede){ return `<header class="page-head"><h1>${esc(title)}</h1>${lede?`<p>${lede}</p>`:""}</header>`; }

/* ============================== date navigation (backfill) ============================== */
function fmtLongDate(k){ return new Date(k+"T00:00:00").toLocaleDateString(undefined,{weekday:"long",day:"numeric",month:"long",year:"numeric"}); }
function fmtShortDate(k){ return new Date(k+"T00:00:00").toLocaleDateString(undefined,{weekday:"short",day:"numeric",month:"short"}); }
function shiftSelDate(n){ const d=new Date(S.selDate+"T00:00:00"); d.setDate(d.getDate()+n); setSelDate(keyOf(d)); render(); }
function dateNavHTML(){
  const editing=!isSelToday(), dstat=dayStatus(selDay());
  return `<div class="datenav" role="group" aria-label="Choose a day to log">
    <button class="dn-step" data-date-prev aria-label="Previous day" title="Previous day">‹</button>
    <div class="dn-mid">
      <span class="dn-label">${esc(fmtShortDate(S.selDate))}${editing?"":" · Today"}</span>
      <input type="date" id="selDatePick" value="${S.selDate}" max="${todayKey()}" aria-label="Pick a date to log">
    </div>
    <button class="dn-step" data-date-next aria-label="Next day" title="Next day" ${S.selDate>=todayKey()?"disabled":""}>›</button>
    ${editing?`<button class="ghost" data-date-today>Today</button>`:""}
  </div>
  ${editing
    ? `<div class="editbanner"><span>Editing: ${esc(fmtLongDate(S.selDate))}</span><span class="statuspill${dstat.status==="Logged"?" full":dstat.status==="In progress"?" part":""}" id="dayStatusPill"><i></i>${dstat.status} · ${dstat.n}/${dstat.total} areas</span></div>`
    : `<div style="margin-bottom:14px"><span class="statuspill${dstat.status==="Logged"?" full":dstat.status==="In progress"?" part":""}" id="dayStatusPill"><i></i>${dstat.status} · ${dstat.n}/${dstat.total} areas</span></div>`}`;
}
function exportBackup(){
  const payload={ version:SCHEMA_VERSION, exportedAt:new Date().toISOString(), profile:S.profile, days:savedDays(), tasks:S.tasks, goals:S.goals };
  const blob=new Blob([JSON.stringify(payload,null,2)],{type:"application/json"});
  const a=document.createElement("a"); a.href=URL.createObjectURL(blob); a.download="daily-ops-backup-"+todayKey()+".json";
  document.body.appendChild(a); a.click(); a.remove(); setTimeout(()=>URL.revokeObjectURL(a.href),10000);
  markBackup(); showToast("Backup downloaded",3000);
}
function stepper(id,val,unit){
  return `<div class="stepper"><button data-step="${id}" data-dir="-1" aria-label="Decrease">−</button><span class="val" id="v-${id}">${val}${unit?" "+unit:""}</span><button data-step="${id}" data-dir="1" aria-label="Increase">+</button></div>`;
}
function metric(id,label,sub,val,unit,target){
  const pct = target? Math.min(100,Math.round(val/target*100)) : 0;
  return `<div class="metric"><div class="lab"><b>${label}</b><span>${sub}${target?` · goal ${target}${unit?" "+unit:""}`:""}</span>${target?`<div class="mbar"><i id="pb-${id}" style="width:${pct}%"></i></div>`:""}</div>${stepper(id,val,unit)}</div>`;
}
function seg(field,labels,val){
  return `<div class="seg" data-scale="${field}">${labels.map((l,i)=>`<button data-val="${i+1}" aria-pressed="${val===i+1}"><b>${i+1}</b><span>${l}</span></button>`).join("")}</div>`;
}
function areaField(field,label,ph,val,rows){
  return `<div class="field"><label class="fl" for="f-${field}">${label}</label><textarea id="f-${field}" data-field="${field}" rows="${rows||3}" placeholder="${esc(ph||"")}">${esc(val)}</textarea></div>`;
}

/* ---------- charts ---------- */
function barChart(keys,vals,o){
  const H=o.H||110, max=o.max, target=o.target;
  const cols=keys.map((k,i)=>{
    const v=vals[i], has=v!=null;
    const h=has?Math.max(3,Math.round(Math.min(v,max)/max*H)):3;
    const c=has?o.color(v):"rgba(255,255,255,.08)";
    const lbl=new Date(k+"T00:00:00").toLocaleDateString(undefined,{weekday:"narrow"});
    return `<div class="col"><div class="bv">${has&&o.showVal?(o.fmt?o.fmt(v):v):""}</div><div class="bar" style="height:${h}px;background:${c}" title="${k}: ${has?(o.fmt?o.fmt(v):v):"not logged"}"></div><div class="tl">${lbl}</div></div>`;
  }).join("");
  const line = target? `<div class="tline" style="bottom:${20+Math.round(Math.min(target,max)/max*H)}px"><span>${o.targetLabel||"target"}</span></div>`:"";
  return `<div class="bars" style="height:${H+40}px">${cols}${line}</div>`;
}
function lineChart(keys,series,label){
  const W=640,H=200,L=30,R=10,T=12,B=26,n=keys.length;
  const X=i=>L+(W-L-R)*i/(n-1), Y=v=>T+(H-T-B)*(1-(v-1)/4);
  let g="";
  for(let v=1;v<=5;v++) g+=`<line x1="${L}" x2="${W-R}" y1="${Y(v)}" y2="${Y(v)}" style="stroke:rgba(255,255,255,.07)"/><text x="${L-9}" y="${Y(v)+4}" text-anchor="end" style="fill:var(--ink-3)" font-size="11">${v}</text>`;
  keys.forEach((k,i)=>{ if(i%2===0||i===n-1){ g+=`<text x="${X(i)}" y="${H-7}" text-anchor="middle" style="fill:var(--ink-3)" font-size="11">${new Date(k+"T00:00:00").getDate()}</text>`; } });
  series.forEach(s=>{
    let d="",prev=false;
    s.vals.forEach((v,i)=>{ if(v==null){prev=false;return;} d+=(prev?"L":"M")+X(i).toFixed(1)+" "+Y(v).toFixed(1)+" "; prev=true; });
    g+=`<path d="${d}" fill="none" style="stroke:${s.color}" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round" ${s.dash?`stroke-dasharray="${s.dash}"`:""}/>`;
    s.vals.forEach((v,i)=>{ if(v!=null) g+=`<circle cx="${X(i)}" cy="${Y(v)}" r="3.2" style="fill:${s.color}"/>`; });
  });
  return `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto" role="img" aria-label="${esc(label)}">${g}</svg>`;
}
function last14(){ const ks=[]; for(let i=13;i>=0;i--) ks.push(keyOffset(i)); return ks; }

/* ============================== TODAY ============================== */
function greet(){
  const h=new Date().getHours();
  const g=h<5?"Up late":h<12?"Good morning":h<17?"Good afternoon":"Good evening";
  return g+(S.profile.name?", "+S.profile.name:"");
}
function rhythmSteps(t){
  return [
    { label:"Log last night's sleep", hint:"Bedtime, wake time and how it felt", done:t.sleep>0, go:"sleep" },
    { label:"Choose today's hard thing", hint:"One thing you'll do on purpose", done:!!(t.hard||"").trim(), go:"mind" },
    { label:"Check in on your mood", hint:"Mood, energy and stress", done:t.mood>0, go:"mood" },
    { label:"Evening review", hint:"Three questions, two minutes", done:!!((t.rvControl||"")+(t.rvProud||"")+(t.rvChange||"")).trim(), go:"mind" }
  ];
}
function focusTasks(){
  const tk=todayKey();
  return S.tasks.filter(t=>!t.done && (t.focus || (t.due && t.due<=tk)))
    .sort((a,b)=>(b.focus?1:0)-(a.focus?1:0) || ((a.due||"9999")<(b.due||"9999")?-1:1));
}
/* Merges the routine for a given date with any tasks due that date, so Today shows
   one combined schedule instead of two disconnected lists. Tasks stay the same
   underlying objects (looked up by id) — nothing is duplicated. */
function dayAgenda(k){
  const dow=dowOfKey(k);
  const list=(S.profile.routine[dow]||[]).map(s=>({ t:s.t||"", what:s.what, tag:s.tag, kind:"routine" }));
  const dueTasks=S.tasks.filter(x=>x.due===k).map(x=>({ t:x.dueTime||"", what:x.title, tag:x.type, kind:"task", id:x.id, done:!!x.done }));
  const merged=list.concat(dueTasks);
  const timed=merged.filter(x=>x.t).sort((a,b)=>a.t<b.t?-1:1);
  const untimed=merged.filter(x=>!x.t);
  return { timed, untimed };
}
function tabToday(){
  const t=selDay(), p=S.profile, st=computeStats(t);
  const [v,vs]=verdictFor(st.sc,t);
  const C=r=>2*Math.PI*r;
  const arc=(id,r,col)=>`<circle class="track" cx="88" cy="88" r="${r}"/><circle class="arc" id="${id}" cx="88" cy="88" r="${r}" style="stroke:${col};stroke-dasharray:${C(r)};stroke-dashoffset:${C(r)};opacity:0"/>`;
  const steps=rhythmSteps(t), nextIdx=steps.findIndex(s=>!s.done);
  const ag=dayAgenda(S.selDate);
  const nowM=new Date().getHours()*60+new Date().getMinutes();
  let cur=-1; if(isSelToday()) ag.timed.forEach((s,i)=>{ if(toMin(s.t)<=nowM) cur=i; });
  const ft=focusTasks(), shown=ft.slice(0,5);
  const dr=p.drains;
  return `
  <header class="page-head"><h1>${esc(greet())}</h1></header>
  ${dateNavHTML()}

  <section class="hero">
    <div class="rings" id="rings" role="img" aria-label="Day score ${st.sc}, sleep score ${st.ss}, mind score ${st.ms}">
      <svg viewBox="0 0 176 176"><g transform="rotate(-90 88 88)">${arc("rDay",78,"var(--gold)")}${arc("rSleep",62,"var(--sleep)")}${arc("rMind",46,"var(--mind)")}</g></svg>
      <div class="mid"><b id="dNum">${st.sc}</b><span>day score</span></div>
    </div>
    <div>
      <div class="verdict" id="verdict">${esc(v)}</div>
      <p class="vsub" id="verdictSub">${esc(vs)}</p>
      <div class="legend">
        <span class="chip"><i style="background:var(--gold)"></i>Day <b id="lDay">${st.sc}</b></span>
        <button class="chip" data-go="sleep"><i style="background:var(--sleep)"></i>Sleep <b id="lSleep">${st.ss}</b></button>
        <button class="chip" data-go="mind"><i style="background:var(--mind)"></i>Mind <b id="lMind">${st.ms}</b></button>
      </div>
      <div class="streaks">
        <div><b id="stkLog">${st.logStreak}</b><span>days logged in a row</span></div>
        <div><b id="stkGood">${st.goodStreak}</b><span>days above 60</span></div>
        <div><b id="stkHard">${st.hardStreak}</b><span>hard things in a row</span></div>
        <div><b id="stk7">${st.avg7==null?"—":st.avg7}</b><span>7-day average</span></div>
      </div>
    </div>
  </section>

  <section class="panel">
    <h2>Your day in four steps</h2>
    <p class="hint">Each one takes about a minute. Do them in order and the rest of the day gets easier.</p>
    ${steps.map((s,i)=>`<button class="step ${s.done?"done":""} ${i===nextIdx?"next":""}" data-go="${s.go}"><span class="dot">${svg("check")}</span><span class="t"><b>${esc(s.label)}</b><span>${esc(s.hint)}</span></span>${svg("chev")}</button>`).join("")}
  </section>

  ${(ag.timed.length||ag.untimed.length)?`<section class="panel"><h2>${isSelToday()?"Today's schedule":"That day's schedule"}</h2>
    <p class="hint">Routine blocks and anything due that day, in order.</p>
    <div style="margin-top:14px">
      ${ag.timed.map((s,i)=>{
        const rowCls = (cur>=0&&i===cur)?"now":"later";
        const doneAttr = s.kind==="task" ? ` data-task-toggle="${s.id}"` : "";
        return `<div class="${rowCls}"${s.kind==="task"?` style="cursor:pointer"${doneAttr} role="button" aria-pressed="${!!s.done}"`:""}><span class="tm">${esc(s.t)}</span><span class="wt">${(cur>=0&&i===cur)?"<small>Now</small>":""}<span class="agenda-tag ${s.kind}">${s.kind==="task"?"Task":"Routine"}</span> ${esc(s.what)}${s.kind==="task"&&s.done?" ✓":""}</span></div>`;
      }).join("")}
      ${ag.untimed.length?`<div style="margin-top:10px;padding-top:10px;border-top:1px solid var(--line)"><p class="hint" style="margin-bottom:8px">No fixed time</p>
        ${ag.untimed.map(s=>`<div class="later"${s.kind==="task"?` style="cursor:pointer" data-task-toggle="${s.id}" role="button" aria-pressed="${!!s.done}"`:""}><span class="agenda-tag ${s.kind}">${s.kind==="task"?"Task":"Routine"}</span><span style="margin-left:8px">${esc(s.what)}${s.kind==="task"&&s.done?" ✓":""}</span></div>`).join("")}
      </div>`:""}
    </div>
    <div style="margin-top:8px"><button class="ghost" data-go="plan">Open full routine</button></div></section>`:""}

  <section class="panel">
    <h2>Focus for today</h2>
    <p class="hint">Starred tasks and anything due today or overdue.</p>
    <div class="row" style="margin-bottom:14px;flex-wrap:nowrap">
      <input type="text" id="qTitle" data-enter="qAdd" placeholder="Add something to do${isSelToday()?" today":" on this date"}" aria-label="New task">
      <button class="btn" id="qAdd">Add</button>
    </div>
    ${shown.map(taskCard).join("") || `<p class="empty">Nothing pressing. Add what you want to finish today, or star a task in Tasks.</p>`}
    ${ft.length>5?`<button class="ghost" data-go="tasks">See all ${ft.length} in Tasks</button>`:""}
  </section>

  <div class="grid2">
    <section class="panel">
      <h2>Non-negotiables</h2>
      <p class="hint">Mandatory, not optional. Edit the list in Setup.</p>
      <div class="checks">
        ${p.compulsory.map(h=>`<button class="check" data-comp="${esc(h)}" aria-pressed="${!!t.compulsory[h]}"><span class="box">${svg("check")}</span><span class="txt">${esc(h)}</span></button>`).join("")}
        ${p.compulsory.length?"":`<p class="empty">No items yet. Add three in Setup.</p>`}
      </div>
    </section>
    <section class="panel">
      <h2>Not to do</h2>
      <p class="hint">Tick it if you stayed away from it today.</p>
      <div class="checks">
        ${p.notToDo.map(h=>`<button class="check" data-avoid="${esc(h)}" aria-pressed="${!!t.notToDo[h]}"><span class="box">${svg("check")}</span><span class="txt">Avoided: ${esc(h)}</span></button>`).join("")}
        ${p.notToDo.length?"":`<p class="empty">Nothing on your avoid-list yet. Add it in Setup.</p>`}
      </div>
    </section>
  </div>

  <section class="panel" style="margin-top:16px">
    <h2>Work and body</h2>
    <p class="hint">Sleep lives in Sleep and stillness lives in Mind. Log the rest here.</p>
    ${metric("deep","Deep work","phone away, one thing only",t.deep,"h",p.targets.deep)}
    ${metric("study","College study","lectures revised, assignments",t.study,"h",p.targets.study)}
    ${metric("move","Movement","gym, run, court, long walk",t.move,"min",p.targets.move)}
    ${metric("water","Water","glasses",t.water,"",p.targets.water)}
  </section>

  <section class="panel">
    <h2>Drains</h2>
    <p class="hint">Counting these honestly does most of the work. Under the cap costs nothing.</p>
    ${dr.map(d=>`<div class="metric drain"><div class="lab"><b>${esc(d.name)}</b><span>cap ${d.cap}${d.unit?" "+d.unit:""}</span></div>${stepper("drain::"+d.name,(t.drains[d.name]||0),d.unit)}</div>`).join("")}
    ${dr.length?"":`<p class="empty">No drains listed. Add the two that cost you the most time.</p>`}
    <div class="field" style="margin:16px 0 0"><label class="fl" for="f-drainNote">What pulled you off course today?</label><textarea id="f-drainNote" data-field="drainNote" rows="2" placeholder="Name it plainly.">${esc(t.drainNote)}</textarea></div>
  </section>`;
}

/* ============================== SLEEP ============================== */
function bedSpread(ds){
  const v=ds.map(d=>toMin(d.bed)).filter(x=>x!=null).map(m=>m<720?m+1440:m);
  if(v.length<3) return null;
  const mean=v.reduce((a,b)=>a+b,0)/v.length;
  const sd=Math.sqrt(v.reduce((a,b)=>a+(b-mean)**2,0)/v.length);
  return { mean:mean%1440, sd:Math.round(sd) };
}
function sleepMoodInsight(){
  const tgt=S.profile.targets.sleep||8;
  const ds=lastDays(60,d=>d.sleep>0&&d.mood>0);
  const a=ds.filter(d=>d.sleep>=tgt*0.95), b=ds.filter(d=>d.sleep<tgt*0.95);
  if(a.length<2||b.length<2) return "Log sleep and mood for a few more days and this will show how your nights change your days.";
  const ma=r1(avgOf(a,d=>d.mood)), mb=r1(avgOf(b,d=>d.mood));
  return `On days after ${tgt}h or more of sleep, your mood averages <b>${ma}</b>. After shorter nights it averages <b>${mb}</b>.`;
}
function tabSleep(){
  const t=selDay(), p=S.profile, tgt=p.targets.sleep||8;
  const pct=Math.min(100,Math.round(t.sleep/tgt*100));
  const nights=lastDays(7,d=>d.sleep>0);
  const debt=nights.reduce((a,d)=>a+Math.max(0,tgt-d.sleep),0);
  const avg=avgOf(nights,d=>d.sleep);
  const sp=bedSpread(lastDays(14,d=>d.bed));
  const keys=last14(), vals=keys.map(k=>{ const d=day(k); return d&&d.sleep>0?d.sleep:null; });
  const wl=p.windDown||[];
  return `${pageHead("Sleep","Recovery sets the ceiling for everything else. Log last night, then set up tonight.")}${dateNavHTML()}
  <section class="panel">
    <div class="row" style="justify-content:space-between;align-items:flex-start;margin-bottom:6px">
      <h2 style="font-size:17px;font-weight:750">Last night</h2>
      <span class="scorepill">Sleep score <b id="sleepScore" class="num">${sleepScoreOf(t,p)}</b></span>
    </div>
    <div class="grid2" style="margin:14px 0 6px">
      <div class="field" style="margin:0"><label class="fl" for="f-bed">Went to bed</label><input type="time" id="f-bed" class="timein" data-field="bed" value="${esc(t.bed)}"></div>
      <div class="field" style="margin:0"><label class="fl" for="f-wake">Woke up</label><input type="time" id="f-wake" class="timein" data-field="wake" value="${esc(t.wake)}"></div>
    </div>
    <div class="row" style="justify-content:space-between;margin:18px 0 8px">
      <div><span class="bignum"><span id="sleepDur">${t.sleep||0}</span><small>hours</small></span>
        <div class="muted" style="font-size:13px;margin-top:6px">Goal ${tgt} hours</div></div>
      <div>${stepper("sleep",t.sleep,"h")}<div class="muted" style="font-size:12px;margin-top:6px;text-align:right">or adjust directly</div></div>
    </div>
    <div class="mbar" style="max-width:none;margin-bottom:22px"><i id="pb-sleep" style="width:${pct}%"></i></div>
    <div class="seglabel"><b>How did it feel?</b><span>Tap again to clear</span></div>
    ${seg("sleepQ",L_SLEEPQ,t.sleepQ)}
  </section>

  <section class="panel">
    <h2>Last night's wind-down</h2>
    <p class="hint">Tick what you actually did. Edit this list in Setup.</p>
    <div class="checks">
      ${wl.map(w=>`<button class="check" data-wind="${esc(w)}" aria-pressed="${!!(t.windDown&&t.windDown[w])}"><span class="box">${svg("check")}</span><span class="txt">${esc(w)}</span></button>`).join("")}
      ${wl.length?"":`<p class="empty">No wind-down steps yet. Add two or three in Setup.</p>`}
    </div>
  </section>

  <section class="panel">
    <h2>Your rhythm</h2>
    <p class="hint">Based on your last 7 logged nights.</p>
    <div class="stat3">
      <div><b>${avg==null?"—":r1(avg)+"h"}</b><span>average sleep</span></div>
      <div><b>${nights.length?r1(debt)+"h":"—"}</b><span>sleep debt</span></div>
      <div><b>${sp?(sp.sd<=30?"Steady":sp.sd<=60?"Drifting":"Irregular"):"—"}</b><span>${sp?`bedtime around ${fmtTime(sp.mean)}, ±${sp.sd} min`:"log bedtime for 3 nights"}</span></div>
    </div>
  </section>

  <section class="panel">
    <h2>Last 14 nights</h2>
    <p class="hint">Bars show hours slept. The dashed line is your goal.</p>
    ${barChart(keys,vals,{max:Math.max(10,tgt+1.5),target:tgt,targetLabel:tgt+"h goal",H:110,showVal:true,fmt:v=>r1(v),color:v=>v>=tgt*0.95?"var(--sleep)":v>=tgt-1.5?"rgba(143,155,247,.55)":"var(--warn)"})}
  </section>

  <section class="panel">
    <h2>What sleep does to your days</h2>
    <div class="insight">${sleepMoodInsight()}</div>
  </section>`;
}
function paintSleep(){
  const t=selDay(), tgt=S.profile.targets.sleep||8;
  setText("sleepDur",t.sleep||0); setText("v-sleep",t.sleep+" h"); setText("sleepScore",sleepScoreOf(t,S.profile));
  const pb=document.getElementById("pb-sleep"); if(pb) pb.style.width=Math.min(100,Math.round(t.sleep/tgt*100))+"%";
}

/* ============================== MOOD ============================== */
function moodDrivers(){
  const tg=S.profile.targets, ds=lastDays(60,d=>d.mood>0);
  const tests=[
    ["Sleeping enough", d=>d.sleep>=tg.sleep*0.95],
    ["Moving your body", d=>d.move>=tg.move],
    ["Sitting in stillness", d=>d.still>0],
    ["Doing your hard thing", d=>!!d.hardDone],
    ["Finishing deep work", d=>d.deep>=tg.deep*0.8]
  ];
  return tests.map(([n,f])=>{
    const a=ds.filter(f), b=ds.filter(d=>!f(d));
    if(a.length<2||b.length<2) return null;
    const ma=avgOf(a,d=>d.mood), mb=avgOf(b,d=>d.mood);
    return { n, delta:ma-mb, ma, mb, na:a.length, nb:b.length };
  }).filter(Boolean).sort((x,y)=>y.delta-x.delta);
}
function tabMood(){
  const t=selDay(), keys=last14();
  const ser=(f)=>keys.map(k=>{ const d=day(k); return d&&d[f]>0?d[f]:null; });
  const drivers=moodDrivers();
  const freq={}; lastDays(14).forEach(d=>(d.tags||[]).forEach(g=>freq[g]=(freq[g]||0)+1));
  const top=Object.entries(freq).sort((a,b)=>b[1]-a[1]).slice(0,6);
  const recent=[0,1,2,3,4].map(i=>day(keyOffset(i))).filter(d=>d&&d.mood>0).slice(0,3);
  const lowRun=recent.length===3&&recent.every(d=>d.mood<=2);
  return `${pageHead("Mood","Check in honestly. Patterns show up faster than you'd think.")}${dateNavHTML()}
  ${lowRun?`<div class="care">Your last three check-ins were low. That's worth saying out loud to someone you trust — a friend, family, or your college counsellor. You don't have to wait until it feels worse.</div>`:""}
  <section class="panel">
    <h2>How are you right now?</h2>
    <p class="hint">Recorded, never scored. Tap a number again to clear it.</p>
    <div class="field"><div class="seglabel"><b>Mood</b><span>how the day feels</span></div>${seg("mood",L_MOOD,t.mood)}</div>
    <div class="field"><div class="seglabel"><b>Energy</b><span>fuel in the tank</span></div>${seg("energy",L_ENERGY,t.energy)}</div>
    <div class="field" style="margin:0"><div class="seglabel"><b>Stress</b><span>how much pressure you feel</span></div>${seg("stress",L_STRESS,t.stress)}</div>
  </section>

  <section class="panel">
    <h2>What are you feeling?</h2>
    <p class="hint">Naming a feeling makes it easier to handle. Pick any that fit.</p>
    <div class="chips">${FEELINGS.map(g=>`<button class="ghost" data-tag="${g}" aria-pressed="${(t.tags||[]).includes(g)}">${g}</button>`).join("")}</div>
    <div style="margin-top:18px">${areaField("moodNote","What's behind it?","A sentence is enough.",t.moodNote,2)}
    ${areaField("win","One thing that went right","However small.",t.win,2)}</div>
  </section>

  <section class="panel">
    <h2>Last 14 days</h2>
    <p class="hint">Look at the shape, not any single point.</p>
    ${lineChart(keys,[{vals:ser("mood"),color:"var(--mood)"},{vals:ser("energy"),color:"var(--gold)"},{vals:ser("stress"),color:"var(--ink-2)",dash:"5 5"}],"Mood, energy and stress over the last 14 days")}
    <div class="legendrow"><span><i style="border-color:var(--mood)"></i>Mood</span><span><i style="border-color:var(--gold)"></i>Energy</span><span><i style="border-color:var(--ink-2);border-top-style:dashed"></i>Stress</span></div>
  </section>

  <div class="grid2">
    <section class="panel">
      <h2>What lifts your mood</h2>
      <p class="hint">Patterns in your own data, not proof.</p>
      ${drivers.length? drivers.map(x=>`<div class="driver"><div class="top"><span>${x.n}</span><span class="${x.delta>=0?"pos":"neg"} num">${x.delta>=0?"+":""}${r1(x.delta)}</span></div><div class="sub">Mood ${r1(x.ma)} with it (${x.na} days) vs ${r1(x.mb)} without (${x.nb} days)</div></div>`).join("")
        : `<p class="empty">Needs a few more logged days — at least two with and two without each habit.</p>`}
    </section>
    <section class="panel">
      <h2>Feelings this fortnight</h2>
      <p class="hint">What showed up most often.</p>
      ${top.length? top.map(([g,n])=>`<div class="driver"><div class="top"><span>${g}</span><span class="muted num">${n} day${n===1?"":"s"}</span></div></div>`).join("") : `<p class="empty">Pick a few feelings above to start the picture.</p>`}
    </section>
  </div>`;
}

/* ============================== MIND ============================== */
const TM={ dur:600, left:600, running:false, iv:null, endAt:0, mode:"breath", ac:null, phase:-1, msg:"" };
const fmtClock = s => pad2(Math.floor(s/60))+":"+pad2(s%60);
function chime(){
  try{ const ac=TM.ac; if(!ac) return; const o=ac.createOscillator(), g=ac.createGain();
    o.frequency.value=528; g.gain.setValueAtTime(.0001,ac.currentTime);
    g.gain.exponentialRampToValueAtTime(.18,ac.currentTime+.05); g.gain.exponentialRampToValueAtTime(.0001,ac.currentTime+2.4);
    o.connect(g); g.connect(ac.destination); o.start(); o.stop(ac.currentTime+2.5); }catch(e){}
}
function tmUI(){
  const c=document.getElementById("tmClock"); if(!c) return;
  const elapsed=TM.dur-TM.left;
  c.textContent=fmtClock(TM.left);
  setText("tmToggle", TM.running?"Pause":(elapsed>0?"Resume":"Start"));
  document.getElementById("tmLog").hidden = !(elapsed>=60);
  document.getElementById("tmReset").hidden = !(elapsed>0);
  document.querySelectorAll("[data-tm-dur]").forEach(b=>{ b.setAttribute("aria-pressed",String(Number(b.dataset.tmDur)*60===TM.dur)); b.disabled=elapsed>0; });
  document.querySelectorAll("[data-tm-mode]").forEach(b=>{ b.setAttribute("aria-pressed",String(b.dataset.tmMode===TM.mode)); });
  document.getElementById("tmProg").style.width=(elapsed/TM.dur*100)+"%";
  const orb=document.getElementById("orb"), ph=document.getElementById("tmPhase");
  if(TM.mode==="breath"){
    const idx=(TM.running||elapsed>0)?Math.floor((elapsed%16)/4):-1;
    if(idx!==TM.phase){
      TM.phase=idx;
      const sc=idx<0?.8:[1,1,.72,.72][idx];
      orb.style.transform="scale("+sc+")";
    }
    ph.textContent = idx<0 ? "Ready when you are" : ["Breathe in","Hold","Breathe out","Hold"][idx];
  } else {
    orb.style.transform="scale(.8)"; TM.phase=-1;
    ph.textContent = (TM.running||elapsed>0) ? "Sit. Let thoughts pass." : "Ready when you are";
  }
  setText("tmMsg",TM.msg);
  setText("tmToday",(selDay().still||0)+" of "+(S.profile.targets.still||10)+" min today");
}
function tmTick(){
  TM.left=Math.max(0,Math.ceil((TM.endAt-Date.now())/1000));
  if(TM.left<=0){ tmEnd(true); return; }
  tmUI();
}
function tmStart(){
  if(TM.running){ TM.left=Math.max(0,Math.ceil((TM.endAt-Date.now())/1000)); clearInterval(TM.iv); TM.running=false; tmUI(); return; }
  try{ if(!TM.ac) TM.ac=new (window.AudioContext||window.webkitAudioContext)(); if(TM.ac.state==="suspended") TM.ac.resume(); }catch(e){}
  if(TM.left===TM.dur||!TM.dateKey) TM.dateKey=S.selDate;
  TM.msg=""; TM.running=true; TM.endAt=Date.now()+TM.left*1000; TM.iv=setInterval(tmTick,250); tmUI();
}
function tmEnd(auto){
  clearInterval(TM.iv); TM.running=false;
  const elapsed=auto?TM.dur:(TM.dur-Math.max(0,Math.ceil((TM.endAt-Date.now())/1000)));
  const mins=Math.floor(elapsed/60);
  if(mins>0){ const k=TM.dateKey||S.selDate; if(!S.days[k]) S.days[k]=blankDay(k); const t=S.days[k]; t.still=Math.min(1440,r1((t.still||0)+mins)); touch("day",k);
    if(k===S.selDate){ renderHeader(); setText("v-still",t.still+" min"); const pb=document.getElementById("pb-still"); if(pb) pb.style.width=Math.min(100,Math.round(t.still/(S.profile.targets.still||10)*100))+"%"; } }
  TM.msg = mins>0 ? `Logged ${mins} minute${mins===1?"":"s"} of stillness.` : "Nothing logged — sessions under a minute don't count.";
  TM.left=TM.dur; TM.phase=-1; TM.dateKey=null;
  if(auto) chime();
  tmUI();
}
function tmReset(){ clearInterval(TM.iv); TM.running=false; TM.left=TM.dur; TM.phase=-1; TM.msg=""; TM.dateKey=null; tmUI(); }
function tmLogNow(){
  // log time so far without waiting for the timer to finish
  const remaining = TM.running ? Math.max(0,Math.ceil((TM.endAt-Date.now())/1000)) : TM.left;
  TM.endAt = Date.now()+remaining*1000; tmEnd(false);
}

function recentThoughts(){
  const out=[];
  for(let i=0;i<14&&out.length<6;i++){ const k=keyOffset(i), d=day(k); if(d&&d.thoughts) d.thoughts.slice().reverse().forEach(th=>out.push(Object.assign({k},th))); }
  return out.slice(0,6);
}
function tabMind(){
  const t=selDay(), p=S.profile, tg=p.targets.still||10;
  const thoughts=recentThoughts();
  const wk=[]; for(let i=6;i>=0;i--){ const k=keyOffset(i); wk.push({k,d:day(k)}); }
  const hardWeek=wk.filter(x=>x.d&&x.d.hardDone).length;
  const cat=S.pcat, trying=p.trying||[];
  const allHacks=HACKS.map((x,i)=>Object.assign({i},x)).filter(x=>cat==="All"||x.c===cat);
  const hacks=(cat==="All"&&!S.pAll)?allHacks.slice(0,5):allHacks;
  const dow=(k)=>new Date(k+"T00:00:00").toLocaleDateString(undefined,{weekday:"narrow"});
  const dots=(f)=>wk.map(x=>`<span class="d ${x.d&&f(x.d)?"on":""}"></span>`).join("");
  return `${pageHead("Mind","Train the part of you that decides what happens when it gets hard. Small reps, every day.")}${dateNavHTML()}
  <section class="creed">
    <label for="f-creed">My standard</label>
    <input type="text" id="f-creed" data-pfield="creed" value="${esc(p.creed)}" placeholder="Write the sentence you want to live by" maxlength="90">
  </section>

  <div class="grid2">
    <section class="panel">
      <h2>Today's hard thing</h2>
      <p class="hint">Pick one thing you'd rather avoid and do it on purpose.</p>
      <div class="field" style="margin-bottom:0"><label class="fl" for="hard">I will…</label><input type="text" id="hard" data-field="hard" value="${esc(t.hard)}" placeholder="e.g. Start the DBMS record before lunch" maxlength="140"></div>
      <div class="suggest">${HARD_IDEAS.map(h=>`<button class="ghost" data-hard-idea="${esc(h)}">${esc(h)}</button>`).join("")}</div>
      <div class="field"><label class="fl" for="ifthen">If it gets hard, then I will…</label><input type="text" id="ifthen" data-field="ifthen" value="${esc(t.ifthen)}" placeholder="e.g. take three slow breaths and keep going" maxlength="140"></div>
      <button class="donebtn" data-hard-done aria-pressed="${!!t.hardDone}">${svg("check")}<span id="hardDoneTxt">${t.hardDone?"Done — that's a rep":"Mark as done"}</span></button>
    </section>

    <section class="panel">
      <h2>Stillness</h2>
      <p class="hint">Sit, breathe, and let the noise settle. Time is logged for you.</p>
      <div class="chips" style="margin-bottom:6px">${[5,10,15,20].map(m=>`<button class="ghost" data-tm-dur="${m}" aria-pressed="${TM.dur===m*60}">${m} min</button>`).join("")}
        <span style="flex:1"></span>
        <button class="ghost" data-tm-mode="breath" aria-pressed="${TM.mode==="breath"}">Guided breath</button>
        <button class="ghost" data-tm-mode="silent" aria-pressed="${TM.mode==="silent"}">Silent</button></div>
      <div class="orbwrap"><div class="orb" id="orb"></div><div class="orbtxt"><div class="clock" id="tmClock">${fmtClock(TM.left)}</div><div class="phase" id="tmPhase"></div></div></div>
      <div class="tmprog"><i id="tmProg"></i></div>
      <div class="row">
        <button class="btn" id="tmToggle" style="flex:1">Start</button>
        <button class="btn sec" id="tmLog" hidden>Log and end</button>
        <button class="btn sec" id="tmReset" hidden>Reset</button>
      </div>
      <div class="tmnote"><span id="tmMsg"></span></div>
      <div class="metric" style="border-top:1px solid var(--line);margin-top:6px;padding-bottom:0"><div class="lab"><b>Stillness today</b><span id="tmToday"></span><div class="mbar"><i id="pb-still" style="width:${Math.min(100,Math.round((t.still||0)/tg*100))}%"></i></div></div>${stepper("still",t.still,"min")}</div>
    </section>
  </div>

  <section class="panel" style="margin-top:16px">
    <h2>Evening review</h2>
    <p class="hint">Two minutes. This is where the day turns into learning.</p>
    ${areaField("rvControl","What was in my control today, and what did I do with it?","",t.rvControl,3)}
    ${areaField("rvProud","Where did I show up when I didn't feel like it?","",t.rvProud,3)}
    ${areaField("rvChange","What will I do differently tomorrow?","",t.rvChange,3)}
    <div class="field" style="margin:0"><label class="fl" for="f-grat">One thing I'm grateful for</label><input type="text" id="f-grat" data-field="grat" value="${esc(t.grat)}" maxlength="160"></div>
  </section>

  <section class="panel">
    <h2>Reframe a thought</h2>
    <p class="hint">When a thought is dragging you down, write it out and answer it. Ask: is this a fact or a feeling? What would I tell a friend?</p>
    <div class="field"><label class="fl" for="thS">What happened?</label><input type="text" id="thS" placeholder="e.g. I bombed the quiz" maxlength="140"></div>
    <div class="field"><label class="fl" for="thT">The thought that's hurting</label><input type="text" id="thT" placeholder="e.g. I'm just not good enough for this course" maxlength="180"></div>
    <div class="field"><label class="fl" for="thB">A tougher, truer thought</label><input type="text" id="thB" data-enter="saveThought" placeholder="e.g. One quiz is one data point. I know which topics to fix." maxlength="200"></div>
    <button class="btn" id="saveThought">Save reframe</button>
    ${thoughts.length?`<div style="margin-top:20px">${thoughts.map(th=>`<div class="thought"><button class="iconbtn danger" data-th-del="${th.k}|${th.id}" aria-label="Delete reframe">${svg("x")}</button>
      <div class="when">${new Date(th.k+"T00:00:00").toLocaleDateString(undefined,{weekday:"short",day:"numeric",month:"short"})}</div>
      ${th.s?`<div class="lbl">What happened</div><p>${esc(th.s)}</p>`:""}<div class="lbl">The thought</div><p>${esc(th.t)}</p><div class="lbl">The reframe</div><p class="better">${esc(th.b)}</p></div>`).join("")}</div>`:""}
  </section>

  <section class="panel">
    <h2>This week</h2>
    <p class="hint">${hardWeek} hard thing${hardWeek===1?"":"s"} done in the last 7 days. Never skip twice.</p>
    <div class="dotgrid">
      <span></span>${wk.map(x=>`<span class="h">${dow(x.k)}</span>`).join("")}
      <span class="rl">Hard thing</span>${dots(d=>d.hardDone)}
      <span class="rl">Stillness</span>${dots(d=>d.still>0)}
      <span class="rl">Review</span>${dots(d=>(d.rvControl||d.rvProud||d.rvChange))}
    </div>
  </section>

  <section class="panel">
    <h2>Playbook</h2>
    <p class="hint">Ideas that build a stronger mind. Mark one or two as "trying". Not twelve.</p>
    <div class="chips" style="margin-bottom:6px">${HCATS.map(c=>`<button class="ghost" data-pcat="${c}" aria-pressed="${cat===c}">${c}</button>`).join("")}</div>
    ${hacks.map(x=>`<div class="hack"><div class="cat">${x.c}</div><h3>${esc(x.h)}</h3><p>${esc(x.p)}</p><div class="why">${esc(x.w)}</div>
      <button class="ghost" style="margin-top:10px" data-try="${x.i}" aria-pressed="${trying.includes(x.i)}">${trying.includes(x.i)?"Trying this":"Try this"}</button></div>`).join("")}
    ${(cat==="All"&&!S.pAll)?`<button class="btn sec wide" style="margin-top:8px" data-pall>Show all ${allHacks.length} ideas</button>`:""}
  </section>`;
}

/* ============================== TASKS ============================== */
function dueInfo(dateStr){
  if(!dateStr) return {txt:"No date",cls:""};
  const diff=daysBetween(todayKey(),dateStr);
  if(diff<0) return {txt:`${-diff} day${diff===-1?"":"s"} overdue`,cls:"due-urgent"};
  if(diff===0) return {txt:"Due today",cls:"due-urgent"};
  if(diff===1) return {txt:"Due tomorrow",cls:"due-soon"};
  if(diff<=3) return {txt:`Due in ${diff} days`,cls:"due-soon"};
  return {txt:`Due in ${diff} days`,cls:diff>7?"":"due-ok"};
}
function taskCard(t){
  const di=dueInfo(t.due);
  return `<div class="task ${t.done?"done":""}">
    <button class="tick" data-task-toggle="${t.id}" aria-pressed="${!!t.done}" aria-label="${t.done?"Mark not done":"Mark done"}">${svg("check")}</button>
    <div class="tbody">
      <div class="ttitle">${esc(t.title)}</div>
      <div class="tmeta"><span class="pill ${t.type==="college"?"college":""}">${t.type==="college"?"College":"Personal"}</span>${t.subject?`<span>${esc(t.subject)}</span>`:""}<span class="${t.done?"":di.cls}">${t.done?"Done":di.txt}</span>${t.dueTime?`<span>${esc(t.dueTime)}</span>`:""}${t.est?`<span>~${t.est}h</span>`:""}</div>
    </div>
    <button class="iconbtn ${t.focus?"on":""}" data-task-focus="${t.id}" aria-pressed="${!!t.focus}" aria-label="Focus today" title="Focus today">${svg("star")}</button>
    <button class="iconbtn danger" data-task-del="${t.id}" aria-label="Delete task">${svg("x")}</button>
  </div>`;
}
function groupTasks(list){
  const g={overdue:[],today:[],week:[],later:[],none:[]};
  list.forEach(t=>{
    if(!t.due){ g.none.push(t); return; }
    const d=daysBetween(todayKey(),t.due);
    (d<0?g.overdue:d===0?g.today:d<=7?g.week:g.later).push(t);
  });
  Object.values(g).forEach(a=>a.sort((x,y)=>(y.focus?1:0)-(x.focus?1:0)||((x.due||"9999")<(y.due||"9999")?-1:1)));
  return g;
}
function tabTasks(){
  const f=S.tfilter;
  const openAll=S.tasks.filter(t=>!t.done);
  const open=openAll.filter(t=>f==="all"||t.type===f);
  const g=groupTasks(open);
  const doneList=S.tasks.filter(t=>t.done&&(f==="all"||t.type===f)).sort((a,b)=>(b.doneAt||"").localeCompare(a.doneAt||"")||(b.updatedAt||0)-(a.updatedAt||0)).slice(0,10);
  const doneWeek=S.tasks.filter(t=>t.done&&t.doneAt&&daysBetween(t.doneAt,todayKey())<7).length;
  const sec=(title,arr,cls)=>arr.length?`<section class="panel"><h2 class="${cls||""}">${title}<em>${arr.length}</em></h2>${arr.map(taskCard).join("")}</section>`:"";
  const cnt=k=>k==="all"?openAll.length:openAll.filter(t=>t.type===k).length;
  return `${pageHead("Tasks","One list for college and life. Star what matters today.")}
  <section class="panel">
    <h2>Add a task</h2>
    <div class="field" style="margin-top:14px"><label class="fl" for="tTitle">What needs doing?</label><input type="text" id="tTitle" data-enter="addTask" placeholder="DBMS record — normalization problems"></div>
    <div class="grid2" style="margin-bottom:14px">
      <div><label class="fl" for="tType">Type</label><select id="tType"><option value="personal" ${f==="personal"?"selected":""}>Personal</option><option value="college" ${f==="college"?"selected":""}>College</option></select></div>
      <div><label class="fl" for="tDue">Due date</label><input type="date" id="tDue"></div>
    </div>
    <details class="more"><summary>More options</summary>
      <div class="grid2"><div><label class="fl" for="tSubject">Subject</label><input type="text" id="tSubject" placeholder="optional"></div>
      <div><label class="fl" for="tEst">Hours it needs</label><input type="number" id="tEst" min="0" step="0.5" placeholder="optional"></div></div>
    </details>
    <div class="row"><button class="ghost" id="tFocus" data-toggle-self aria-pressed="false">Focus today</button><span style="flex:1"></span><button class="btn" id="addTask">Add task</button></div>
  </section>

  <div class="statline"><span><b>${openAll.length}</b>open</span><span><b>${doneWeek}</b>finished this week</span></div>
  <div class="chips" style="margin-bottom:16px">${[["all","All"],["college","College"],["personal","Personal"]].map(([k,l])=>`<button class="ghost" data-tfilter="${k}" aria-pressed="${f===k}">${l} · ${cnt(k)}</button>`).join("")}</div>

  ${sec("Overdue",g.overdue,"bad")}${sec("Today",g.today)}${sec("Next 7 days",g.week)}${sec("Later",g.later)}${sec("No date",g.none)}
  ${open.length?"":`<section class="panel"><p class="empty">Nothing pending here. Either you're ahead, or something hasn't been written down.</p></section>`}
  ${doneList.length?`<section class="panel"><h2>Finished<em>${doneList.length}</em></h2>${doneList.map(taskCard).join("")}</section>`:""}`;
}

/* ============================== PLAN ============================== */
function tabPlan(){
  const sub=S.ptab;
  const tabs=[["routine","Routine"],["goals","Goals"],["calendar","Calendar"]];
  return `${pageHead("Plan","Your week, your goals, your deadlines.")}
    <div class="subtabs" role="tablist">${tabs.map(([k,l])=>`<button role="tab" data-ptab="${k}" aria-selected="${sub===k}">${l}</button>`).join("")}</div>
    ${sub==="goals"?planGoals():sub==="calendar"?planCalendar():planRoutine()}`;
}
function goalCard(g){
  const todayS=todayKey();
  const total=Math.max(1, daysBetween(g.start,g.target));
  const elapsed=Math.max(0, Math.min(total, daysBetween(g.start,todayS)));
  const pct=g.done?100:Math.round(elapsed/total*100);
  const remain=daysBetween(todayS,g.target);
  const remainTxt=g.done?"Achieved":remain<0?`${-remain} day${remain===-1?"":"s"} past target`:remain===0?"Today is the day":`${remain} day${remain===1?"":"s"} left`;
  return `<div class="goal ${g.done?"done":""}">
    <div class="goal-top">
      <div><div class="title">${esc(g.title)}</div><div class="sub">${esc(g.start)} to ${esc(g.target)} · ${total} day target</div></div>
      <div class="row" style="gap:6px;flex-wrap:nowrap">
        <button class="ghost" data-goal-done="${g.id}">${g.done?"Reopen":"Mark done"}</button>
        <button class="iconbtn danger" data-goal-del="${g.id}" aria-label="Delete goal">${svg("x")}</button>
      </div>
    </div>
    <div class="track"><div class="fill" style="width:${pct}%;${remain<0&&!g.done?"background:var(--bad)":""}"></div></div>
    <div class="foot"><span>${pct}% of the time elapsed</span><span class="${remain<0&&!g.done?"due-urgent":""}">${remainTxt}</span></div>
    ${g.notes?`<div class="note">${esc(g.notes)}</div>`:""}
  </div>`;
}
function planGoals(){
  const open=S.goals.filter(g=>!g.done).sort((a,b)=>a.target<b.target?-1:1);
  const done=S.goals.filter(g=>g.done);
  return `
  <section class="panel">
    <h2>Set a goal</h2>
    <p class="hint">Give it a real deadline. "In this many days, this is done" is the whole point.</p>
    <div class="field"><label class="fl" for="gTitle">The goal</label><input type="text" id="gTitle" placeholder="Finish DBMS module 3 and 2 mock tests"></div>
    <div class="grid2" style="margin-bottom:14px">
      <div><label class="fl" for="gStart">Start date</label><input type="date" id="gStart"></div>
      <div><label class="fl" for="gTarget">Target date</label><input type="date" id="gTarget"></div>
    </div>
    <div class="field"><label class="fl" for="gNotes">Why this, why now? (optional)</label><textarea id="gNotes" rows="2" placeholder="One line is enough."></textarea></div>
    <button class="btn" id="addGoal">Add goal</button><p class="ferr" id="gErr" role="alert"></p>
  </section>
  <section class="panel"><h2>In progress${open.length?`<em>${open.length}</em>`:""}</h2>
    ${open.map(goalCard).join("")||`<p class="empty">No active goals. A tracker without a destination is just a diary.</p>`}
  </section>
  ${done.length?`<section class="panel"><h2>Achieved<em>${done.length}</em></h2>${done.map(goalCard).join("")}</section>`:""}`;
}
function monthLabel(d){ return d.toLocaleDateString(undefined,{month:"long",year:"numeric"}); }
function planCalendar(){
  const m=S.calMonth, y=m.getFullYear(), mo=m.getMonth();
  const first=new Date(y,mo,1), startOffset=(first.getDay()+6)%7, daysInMonth=new Date(y,mo+1,0).getDate();
  const cells=[]; for(let i=0;i<startOffset;i++) cells.push(`<div class="calcell pad"></div>`);
  const tk=todayKey();
  for(let d=1; d<=daysInMonth; d++){
    const k=keyOf(new Date(y,mo,d)), rec=day(k), logged=isLogged(rec), sc=logged?scoreOf(rec,S.profile):null;
    const hasTask=S.tasks.some(t=>t.due===k&&!t.done), hasGoal=S.goals.some(g=>g.target===k&&!g.done);
    const dots=(hasTask?`<span class="dot" style="background:var(--warn);left:${hasGoal?"38%":"50%"};transform:translateX(-50%)"></span>`:"")+(hasGoal?`<span class="dot" style="background:var(--good);left:${hasTask?"62%":"50%"};transform:translateX(-50%)"></span>`:"");
    cells.push(`<button class="calcell ${k===tk?"today":""} ${k===S.calSel?"sel":""}" data-cal-day="${k}" aria-label="${k}" style="${logged?`border-color:${scoreColor(sc)}`:""}"><span class="dnum" style="${logged?`color:${scoreColor(sc)}`:""}">${d}</span>${dots}</button>`);
  }
  let detail="";
  if(S.calSel){
    const sel=day(S.calSel), scS=sel&&isLogged(sel)?scoreOf(sel,S.profile):null;
    const selTasks=S.tasks.filter(t=>t.due===S.calSel), selGoals=S.goals.filter(g=>g.target===S.calSel);
    const bits=[]; if(sel&&sel.sleep>0) bits.push(`Sleep ${sel.sleep}h`); if(sel&&sel.mood>0) bits.push(`Mood ${sel.mood}/5`); if(sel&&sel.hardDone) bits.push("Hard thing done");
    detail=`<div class="caldetail">
      <h3>${new Date(S.calSel+"T00:00:00").toLocaleDateString(undefined,{weekday:"long",day:"numeric",month:"long"})}</h3>
      <p class="muted" style="margin-bottom:12px;font-size:13.5px">${scS==null?"Not logged.":"Day score "+scS+(bits.length?" · "+bits.join(" · "):"")}${sel&&sel.win?`<br>${esc(sel.win)}`:""}</p>
      ${selTasks.map(taskCard).join("")}
      ${selGoals.map(g=>`<div class="row" style="font-size:14px;color:var(--ink-2);margin-bottom:8px">Goal target: ${esc(g.title)}</div>`).join("")}
      ${(!selTasks.length&&!selGoals.length)?`<p class="empty">Nothing due and no goal target on this date.</p>`:""}
    </div>`;
  }
  return `<section class="panel">
    <div class="calnav"><button data-cal-prev aria-label="Previous month">‹</button><b>${monthLabel(m)}</b><button data-cal-next aria-label="Next month">›</button></div>
    <div class="calgrid">${["Mon","Tue","Wed","Thu","Fri","Sat","Sun"].map(d=>`<div class="dh">${d}</div>`).join("")}${cells.join("")}</div>
    <div class="legendrow" style="margin-top:14px"><span><i style="border-color:var(--warn)"></i>Task due</span><span><i style="border-color:var(--good)"></i>Goal target</span></div>
    ${detail}
  </section>`;
}
function planRoutine(){
  const dow=S.dow, list=(S.profile.routine[dow]||[]).map((s,i)=>Object.assign({_i:i},s)).sort((a,b)=>a.t<b.t?-1:1);
  const isToday=dow===currentDow(), nowM=new Date().getHours()*60+new Date().getMinutes();
  let cur=-1; if(isToday) list.forEach((s,i)=>{ if(toMin(s.t)<=nowM) cur=i; });
  const hasMind=DOWS.some(d=>(S.profile.routine[d]||[]).some(s=>s.tag==="mind"));
  return `
  ${hasMind?"":`<section class="panel" style="border-color:var(--mind)"><h2>Add mind blocks to your week</h2><p class="hint" style="margin-bottom:12px">A 10-minute stillness block in the morning and a short evening review, on every day. You can edit or remove them after.</p><button class="btn sec" style="border-color:var(--mind)" data-add-mind>Add to every day</button></section>`}
  <section class="panel">
    <h2>Your week, your times</h2>
    <p class="hint">Each day has its own schedule. Set college for whatever time it actually starts.</p>
    <div class="dowtabs">${DOWS.map(dw=>`<button data-dow="${dw}" aria-selected="${dw===S.dow}">${DOW_LABEL[dw]}</button>`).join("")}</div>
    ${list.map((s,i)=>`<div class="slot ${isToday&&i===cur?"now":""}">
        <span class="time">${esc(s.t)}</span><span class="what">${esc(s.what)}</span><span class="tag"><i style="background:${TAGCOL[s.tag]||"var(--ink-3)"}"></i>${esc(s.tag||"")}</span>
        <button class="iconbtn danger" data-slot-del="${s._i}" aria-label="Remove block">${svg("x")}</button>
      </div>`).join("") || `<p class="empty">Nothing set for ${DOW_LABEL[dow]}.</p>`}
    <div class="row" style="margin-top:12px"><button class="ghost" data-copy-mon>Copy Monday's schedule here</button></div>
  </section>
  <section class="panel">
    <h2>Add a block to ${DOW_LABEL[dow]}</h2>
    <div class="grid3" style="margin:14px 0">
      <div><label class="fl" for="slTime">Time</label><input type="time" id="slTime" value="09:00"></div>
      <div><label class="fl" for="slTag">Type</label><select id="slTag">${["anchor","deep","college","study","body","mind","life"].map(x=>`<option value="${x}">${x}</option>`).join("")}</select></div>
      <div style="grid-column:span 1"><label class="fl" for="slWhat">What happens</label><input type="text" id="slWhat" data-enter="addSlot" placeholder="e.g. College"></div>
    </div>
    <button class="btn" id="addSlot">Add block</button>
  </section>`;
}

/* ============================== INSIGHTS ============================== */
function periodStats(from,to){
  const p=S.profile, ds=[];
  for(let i=from;i<=to;i++){ const d=day(keyOffset(i)); if(d&&isLogged(d)) ds.push(d); }
  return { n:ds.length, day:avgOf(ds,d=>scoreOf(d,p)), sleep:avgOf(ds.filter(d=>d.sleep>0),d=>d.sleep), mood:avgOf(ds.filter(d=>d.mood>0),d=>d.mood),
    mind:avgOf(ds,d=>mindScoreOf(d,p)), hard:ds.filter(d=>d.hardDone).length };
}
function deltaHTML(cur,prev,dp,unit){
  if(cur==null||prev==null) return `<span class="muted">—</span>`;
  const d=cur-prev, s=Math.abs(d)<0.05?"same":(d>0?"+":"−")+Math.abs(d).toFixed(dp)+(unit||"");
  return `<span class="${Math.abs(d)<0.05?"muted":d>0?"pos":"neg"} num">${s}</span>`;
}
function tabInsights(){
  const p=S.profile, keys=last14();
  const scores=keys.map(k=>{ const d=day(k); return d&&isLogged(d)?scoreOf(d,p):null; });
  const logged=lastDays(14);
  const avg=f=>avgOf(logged,f)||0;
  const heat=[]; for(let i=55;i>=0;i--){ const d=day(keyOffset(i)); const s=d&&isLogged(d)?scoreOf(d,p):null; heat.push(`<i style="${s==null?"":"background:"+scoreColor(s)}" title="${keyOffset(i)}${s==null?"":": "+s}"></i>`); }
  const compLines=p.compulsory.map(h=>{ let hit=0,tot=0; for(let i=0;i<14;i++){ const d=day(keyOffset(i)); if(d&&isLogged(d)){ tot++; if(d.compulsory[h]) hit++; } } const pc=tot?Math.round(hit/tot*100):0;
    return `<div class="hab"><div class="name"><span>${esc(h)}</span><em>${hit}/${tot}</em></div><div class="track"><div class="fill" style="width:${pc}%;background:${pc>=70?"var(--good)":pc>=40?"var(--warn)":"var(--bad)"}"></div></div></div>`; }).join("");
  const drainLines=p.drains.map(dr=>{ let sum=0; for(let i=0;i<14;i++){ const d=day(keyOffset(i)); if(d&&isLogged(d)) sum+=d.drains[dr.name]||0; }
    return `<div class="metric drain"><div class="lab"><b>${esc(dr.name)}</b><span>14-day total</span></div><b class="num" style="color:var(--bad)">${r1(sum)}${dr.unit?" "+dr.unit:""}</b></div>`; }).join("");
  const a=periodStats(0,6), b=periodStats(7,13);
  const f=(v,dp)=>v==null?"—":v.toFixed(dp);
  return `${pageHead("Insights","Look at the shape of the weeks, not single days.")}
  <section class="panel">
    <h2>This week vs last week</h2>
    <p class="hint">Seven days each. Grey means not enough data yet.</p>
    <div class="cmp">
      <span class="h"></span><span class="h">This week</span><span class="h">Last week</span><span class="h">Change</span>
      <span class="r">Day score</span><span class="n">${f(a.day,0)}</span><span class="n">${f(b.day,0)}</span>${deltaHTML(a.day,b.day,0)}
      <span class="r">Sleep (hours)</span><span class="n">${f(a.sleep,1)}</span><span class="n">${f(b.sleep,1)}</span>${deltaHTML(a.sleep,b.sleep,1,"h")}
      <span class="r">Mood (of 5)</span><span class="n">${f(a.mood,1)}</span><span class="n">${f(b.mood,1)}</span>${deltaHTML(a.mood,b.mood,1)}
      <span class="r">Mind score</span><span class="n">${f(a.mind,0)}</span><span class="n">${f(b.mind,0)}</span>${deltaHTML(a.mind,b.mind,0)}
      <span class="r">Hard things done</span><span class="n">${a.hard}</span><span class="n">${b.hard}</span>${deltaHTML(a.hard,b.hard,0)}
    </div>
    <div class="field" style="margin:20px 0 0"><label class="fl" for="f-weekFocus">The one thing I'll change next week</label><input type="text" id="f-weekFocus" data-pfield="weekFocus" value="${esc(p.weekFocus)}" placeholder="Just one." maxlength="140"></div>
  </section>
  <section class="panel"><h2>Day score, last 14 days</h2><p class="hint">Green is 60 and above, amber is 35 to 59, red is below 35.</p>
    ${barChart(keys,scores,{max:100,H:110,showVal:true,color:scoreColor})}</section>
  <section class="panel"><h2>Your averages</h2><p class="hint">Across ${logged.length} logged day${logged.length===1?"":"s"} in the last two weeks.</p>
    <div class="avgs">
      <div class="avg"><b>${r1(avgOf(logged.filter(d=>d.sleep>0),d=>d.sleep)||0)}</b><span>hrs sleep</span></div>
      <div class="avg"><b>${r1(avg(d=>d.deep))}</b><span>hrs deep work</span></div>
      <div class="avg"><b>${r1(avg(d=>d.study))}</b><span>hrs studying</span></div>
      <div class="avg"><b>${Math.round(avg(d=>d.move))}</b><span>min moving</span></div>
      <div class="avg"><b>${Math.round(avg(d=>d.still))}</b><span>min still</span></div>
      <div class="avg"><b>${r1(avgOf(logged.filter(d=>d.mood>0),d=>d.mood)||0)}</b><span>mood of 5</span></div>
      <div class="avg"><b>${r1(avgOf(logged.filter(d=>d.energy>0),d=>d.energy)||0)}</b><span>energy of 5</span></div>
      <div class="avg"><b>${r1(avgOf(logged.filter(d=>d.stress>0),d=>d.stress)||0)}</b><span>stress of 5</span></div>
    </div></section>
  <section class="panel"><h2>Eight weeks</h2><p class="hint">Each square is a day. Grey means unlogged.</p><div class="heat">${heat.join("")}</div></section>
  <div class="grid2">
    <section class="panel"><h2>Non-negotiable consistency</h2><p class="hint">Last 14 logged days.</p>${compLines||`<p class="empty">Add items in Setup to see this.</p>`}</section>
    <section class="panel"><h2>What's been costing you</h2><p class="hint">Last 14 logged days.</p>${drainLines||`<p class="empty">No drains tracked yet.</p>`}</section>
  </div>`;
}

/* ============================== SETUP ============================== */
function listEditor(title,hint,arr,delAttr,inputId,addId,ph){
  return `<section class="panel"><h2>${title}</h2><p class="hint">${hint}</p>
    ${arr.map((h,i)=>`<div class="item"><span class="txt">${esc(h)}</span><button class="iconbtn danger" ${delAttr}="${i}" aria-label="Remove">${svg("x")}</button></div>`).join("")}
    <div class="row" style="margin-top:12px;flex-wrap:nowrap"><input type="text" id="${inputId}" data-enter="${addId}" placeholder="${ph}"><button class="btn sec" id="${addId}">Add</button></div>
  </section>`;
}
function tabSetup(){
  const p=S.profile;
  const sess=Session.read();
  const healthLabel = Health.mode==="cloud"?"Cloud sync":Health.mode==="degraded"?"Degraded":"Local only";
  return `${pageHead("Setup","Tune your targets, rules and lists. Changes save automatically.")}
  <section class="panel"><h2>Account</h2>
    <div class="kv"><span>Mode</span><b>${healthLabel}</b></div>
    <div class="kv"><span>Session</span><b>${sess&&sess.email?esc(sess.email):"Guest on this device"}</b></div>
    <div class="kv"><span>Data</span><b>Stored in this browser</b></div>
    <div class="row" style="margin-top:14px;gap:10px">
      <button class="btn sec sm" data-route="login">Log in / Sign up</button>
      <button class="btn sec sm" data-logout>Leave app</button>
      ${deferredInstall?`<button class="btn sm" data-install-pwa>Install app</button>`:""}
    </div>
    <p class="hint" style="margin-top:12px;margin-bottom:0">Leaving the app returns you to the home page. Your logs stay on this device until you clear site data.</p>
  </section>
  <section class="panel"><h2>About you</h2>
    <div class="field" style="margin:14px 0 0"><label class="fl" for="f-name">First name (for the greeting)</label><input type="text" id="f-name" data-pfield="name" value="${esc(p.name)}" maxlength="40" placeholder="optional"></div>
  </section>
  ${listEditor("Non-negotiables","Three to seven works. More than that and none get done.",p.compulsory,"data-comp-del","newComp","addComp","Add a non-negotiable")}
  ${listEditor("Not to do","Named things you're actively avoiding.",p.notToDo,"data-avoid-del","newAvoid","addAvoid","Add something to avoid")}
  ${listEditor("Wind-down steps","What a good night starts with. Shown in Sleep.",p.windDown||[],"data-wind-del","newWind","addWind","Add a wind-down step")}
  <section class="panel"><h2>Drains</h2><p class="hint">The cap is what you can have without losing points. Set it honestly.</p>
    ${p.drains.map((d,i)=>`<div class="item"><span class="txt">${esc(d.name)}</span><span class="tag">cap ${d.cap}${d.unit?" "+d.unit:""}</span><button class="iconbtn danger" data-drain-del="${i}" aria-label="Remove">${svg("x")}</button></div>`).join("")}
    <div class="row" style="margin-top:12px">
      <input type="text" id="newDrain" placeholder="Name" style="flex:2;min-width:150px">
      <input type="text" id="newDrainUnit" placeholder="unit" style="flex:1;min-width:70px">
      <input type="number" id="newDrainCap" placeholder="cap" step="0.5" min="0" style="flex:1;min-width:70px">
      <button class="btn sec" id="addDrain">Add</button>
    </div>
  </section>
  <section class="panel"><h2>Targets</h2><p class="hint">What a full day looks like for you.</p>
    <div class="grid2" style="margin-bottom:14px">
      <div><label class="fl" for="tgSleep">Hours of sleep</label><input type="number" id="tgSleep" step="0.5" min="0" value="${p.targets.sleep}"></div>
      <div><label class="fl" for="tgDeep">Hours of deep work</label><input type="number" id="tgDeep" step="0.5" min="0" value="${p.targets.deep}"></div>
      <div><label class="fl" for="tgStudy">Hours of college study</label><input type="number" id="tgStudy" step="0.5" min="0" value="${p.targets.study}"></div>
      <div><label class="fl" for="tgMove">Minutes moving</label><input type="number" id="tgMove" step="5" min="0" value="${p.targets.move}"></div>
      <div><label class="fl" for="tgStill">Minutes of stillness</label><input type="number" id="tgStill" step="1" min="0" value="${p.targets.still}"></div>
      <div><label class="fl" for="tgWater">Glasses of water</label><input type="number" id="tgWater" step="1" min="0" value="${p.targets.water}"></div>
    </div>
    <button class="btn" id="saveTargets">Save targets</button><p class="ferr" id="tgErr" role="alert"></p>
  </section>
  <section class="panel"><h2>How the scores work</h2>
    <p class="hint" style="margin-bottom:10px"><b style="color:var(--ink)">Day score (100).</b> Sleep 14, deep work 18, college study 12, movement 10, stillness 6 — each scaled against your target — plus non-negotiables 25 and not-to-do 15, minus up to 18 for going over your drain caps.</p>
    <p class="hint" style="margin-bottom:10px"><b style="color:var(--ink)">Sleep score (100).</b> Hours against your goal 60, how it felt 25, wind-down steps 15.</p>
    <p class="hint" style="margin-bottom:0"><b style="color:var(--ink)">Mind score (100).</b> Hard thing done 30 (8 for naming it), stillness 25, evening review 25, if–then plan 10, gratitude 10. Mood, energy and stress are recorded but never scored.</p>
  </section>
  <section class="panel"><h2>Reminders</h2>
    <p class="hint">Reminders appear while Daily Ops is open in a tab or installed app. A browser can’t wake a closed page, so nothing is sent when it’s closed. Allow notifications to get a system alert instead of an in-app message.</p>
    ${["dailyLog","deepWork","nightReview","routine"].map(key=>{
      const labels={dailyLog:"Evening log",deepWork:"Deep work start",nightReview:"Night review",routine:"Morning routine"};
      const n=p.notifications[key]||{on:false,time:"09:00"};
      return `<div class="toggle-row">
        <div class="tt"><b>${labels[key]}</b><span>${n.on?"On · "+n.time:"Off"}</span></div>
        <input type="time" data-notif-time="${key}" value="${n.time||"09:00"}" ${n.on?"":"disabled"}>
        <button class="swi" data-notif-toggle="${key}" aria-pressed="${n.on?"true":"false"}" aria-label="Toggle ${labels[key]}"><i></i></button>
      </div>`;
    }).join("")}
    <div class="row" style="margin-top:12px"><button class="btn sec sm" id="requestNotifPerm">Allow browser notifications</button></div>
  </section>
  <section class="panel"><h2>Data & backup</h2>
    <p class="hint">Export a full JSON backup anytime. Import restores profile, days, tasks and goals on this device.</p>
    <div class="row" style="gap:10px;margin-bottom:14px">
      <button class="btn sm" id="exportData">Export backup</button>
      <button class="btn sec sm" id="importData">Import backup</button>
    </div>
    <div id="storageStatus"></div>
    <div class="kv"><span>Last save</span><b>${Health.lastSave?new Date(Health.lastSave).toLocaleString():"—"}</b></div>
    <div class="kv"><span>Last backup mark</span><b>${Health.lastBackup?new Date(Health.lastBackup).toLocaleString():"—"}</b></div>
    <div class="kv"><span>Logged days</span><b>${Object.keys(S.days).filter(k=>isLogged(S.days[k])).length}</b></div>
    <div class="kv"><span>Tasks / goals</span><b>${S.tasks.length} / ${S.goals.length}</b></div>
  </section>
  <section class="panel"><h2>Recovery snapshots</h2>
    <p class="hint">Automatic local snapshots before risky operations. Restore if an import or edit went wrong.</p>
    ${(()=>{ const list=recoveryList(); if(!list.length) return `<p class="empty">No snapshots yet.</p>`;
      return list.map((item,i)=>`<div class="item"><span class="txt">${new Date(item.at).toLocaleString()} · ${esc(item.reason||"snapshot")}</span><button class="btn sec sm" data-recovery-restore="${i}">Restore</button></div>`).join(""); })()}
  </section>
  <section class="panel"><h2>Privacy</h2>
    <p class="hint" style="margin-bottom:10px">Daily Ops stores your data in this browser by default. Nothing is sent to a server unless you connect cloud sync. There are no ads and no third-party trackers in this app.</p>
    <p class="hint" style="margin-bottom:0">Clearing site data in your browser will erase local logs. Export a backup first if you care about the history.</p>
  </section>`;
}
function tabMore(){
  const items=[["plan","Plan","Routine, goals and calendar","plan"],["insights","Insights","Weekly review, trends and what's working","chart"],["setup","Setup","Targets, rules and lists","sliders"]];
  return `${pageHead("More","")}${items.map(([id,n,d,ic])=>`<button class="linkcard" data-go="${id}">${svg(ic)}<span style="flex:1"><b>${n}</b><span>${d}</span></span>${svg("chev")}</button>`).join("")}`;
}

/* ============================== landing / auth / onboard ============================== */
function renderLanding(){
  return `<div class="lp">
  <nav class="lp-nav">
    <div class="lp-brand">${logoSvg(32)}${wordmark()}</div>
    <div class="lp-nav-links">
      <button class="ghost" data-route="login">Log in</button>
      <button class="btn sm" data-route="signup">Start free</button>
    </div>
  </nav>
  <section class="lp-hero">
    <div>
      <div class="lp-kicker"><i></i> Personal performance system</div>
      <h1>Run your life like a system.</h1>
      <p class="lede">A personal operating system for your habits, health, focus, goals and daily execution — private by default, designed for people who take their days seriously.</p>
      <div class="lp-ctas">
        <button class="btn" data-enter-app>Start Your Day</button>
        <button class="btn sec" data-scroll-how>See How It Works</button>
      </div>
      <div class="lp-trust">
        <span><i></i> Works offline</span>
        <span><i></i> Data stays on your device</span>
        <span><i></i> No account required</span>
      </div>
    </div>
    <div class="lp-preview" aria-hidden="true">
      <div class="lp-rings">
        <div class="lp-ring"><span>78</span></div>
        <div class="lp-prev-stats">
          <div><span>Day score</span><b>78</b></div>
          <div><span>Sleep</span><b>82</b></div>
          <div><span>Mind</span><b>64</b></div>
          <div><span>Streak</span><b>12 days</b></div>
        </div>
      </div>
      <div class="lp-prev-row">
        <div class="lp-card"><b>Hard thing</b><span>Phone in another room for deep work</span></div>
        <div class="lp-card"><b>Sleep</b><span>7.4h · quality Good</span></div>
        <div class="lp-card"><b>Mood</b><span>4 / 5 · Steady energy</span></div>
        <div class="lp-card"><b>Stillness</b><span>12 min logged</span></div>
      </div>
    </div>
  </section>

  <section class="lp-sec" id="how">
    <h2>The problem with “trying harder”</h2>
    <p class="sub">Most people don’t fail from lack of ambition. They fail from scattered systems — notes in five places, no clear score for the day, and no honest review.</p>
    <div class="lp-problem">
      <div class="badbox">
        <h3>Without a system</h3>
        <ul>
          <li>Sleep, mood and work live in separate apps</li>
          <li>Goals float without daily anchors</li>
          <li>Bad days feel personal, not diagnostic</li>
          <li>Progress is invisible until it’s gone</li>
        </ul>
      </div>
      <div class="goodbox">
        <h3>With Daily Ops</h3>
        <ul>
          <li>One score that reflects the whole day</li>
          <li>Rings for sleep, mind and execution</li>
          <li>Compulsory habits and drains tracked honestly</li>
          <li>Weekly insight instead of daily self-judgment</li>
        </ul>
      </div>
    </div>
  </section>

  <section class="lp-sec">
    <h2>How Daily Ops works</h2>
    <p class="sub">Four moves, every day. Designed to take minutes, not hours.</p>
    <div class="lp-steps">
      <div class="lp-step"><div class="n">1</div><div><b>Log the night</b><span>Bed, wake, quality. Sleep is upstream of everything else.</span></div></div>
      <div class="lp-step"><div class="n">2</div><div><b>Pick one hard thing</b><span>A single intentional discomfort. Mark it done when it’s done.</span></div></div>
      <div class="lp-step"><div class="n">3</div><div><b>Check mood & energy</b><span>Five-point scales, optional notes. Pattern over perfection.</span></div></div>
      <div class="lp-step"><div class="n">4</div><div><b>Close the loop</b><span>Evening review: what you controlled, what you’re proud of, what changes.</span></div></div>
    </div>
  </section>

  <section class="lp-sec">
    <h2>Built for daily execution</h2>
    <p class="sub">Not another habit streak toy. A calm, serious dashboard for people who want their days to compound.</p>
    <div class="lp-grid3">
      <div class="lp-feat"><div class="ic">${svg("sun")}</div><h3>Today dashboard</h3><p>Rings, verdict, rhythm steps and focus tasks in one place. Know where you stand in seconds.</p></div>
      <div class="lp-feat"><div class="ic">${svg("moon")}</div><h3>Sleep & recovery</h3><p>Hours, quality, wind-down checklist and drivers. Protect the foundation.</p></div>
      <div class="lp-feat"><div class="ic">${svg("mood")}</div><h3>Mood & mind</h3><p>Mood, energy, stress, stillness timer, hard things and thought reframes.</p></div>
      <div class="lp-feat"><div class="ic">${svg("tasks")}</div><h3>Tasks & focus</h3><p>Due dates, focus flags, college/work tags. Clear the queue without noise.</p></div>
      <div class="lp-feat"><div class="ic">${svg("plan")}</div><h3>Plan & goals</h3><p>Weekday routines, goals with progress, and a calendar that shows logged days.</p></div>
      <div class="lp-feat"><div class="ic">${svg("chart")}</div><h3>Insights</h3><p>Heatmaps, streaks, averages and drivers. Review weekly. Change one thing.</p></div>
    </div>
  </section>

  <section class="lp-sec">
    <div class="lp-privacy">
      <h2>Privacy-first by design</h2>
      <p class="sub" style="margin-bottom:0">Your data lives in your browser by default. Export anytime. Optional cloud sync only when you choose it. No ads, no tracking pixels, no selling your days to anyone.</p>
    </div>
  </section>

  <section class="lp-cta-final">
    <h2>Start running the system today</h2>
    <p class="sub" style="margin:0 auto 22px">Free to use. Works offline. Takes under a minute to set up.</p>
    <div class="lp-ctas" style="justify-content:center">
      <button class="btn" data-enter-app>Start Your Day</button>
      <button class="btn sec" data-route="signup">Create account</button>
    </div>
  </section>

  <footer class="lp-footer">
    <div class="lp-brand" style="font-size:15px">${logoSvg(22)}${wordmark()}</div>
    <div style="display:flex;gap:18px;flex-wrap:wrap">
      <a href="#/login">Log in</a>
      <a href="#/signup">Sign up</a>
      <a href="#how" data-scroll-how>How it works</a>
    </div>
    <div>Private by default · Built for performance</div>
  </footer>
</div>`;
}

function renderAuth(mode){
  const titles={login:["Welcome back","Log in to continue your system."],signup:["Create your account","Start free. Your data stays yours."],forgot:["Reset password","We’ll email you a reset link when cloud accounts are connected."]};
  const t=titles[mode]||titles.login;
  const isForgot=mode==="forgot", isSignup=mode==="signup";
  return `<div class="auth-wrap"><div class="auth-card">
    <div class="logo-row">${logoSvg(30)}${wordmark()}</div>
    <h1>${t[0]}</h1>
    <p class="auth-sub">${t[1]}</p>
    ${isForgot?"":`<p class="muted" style="font-size:13px;margin:-10px 0 14px">Accounts aren’t connected yet: this only saves your email on this device. Your data stays in this browser.</p>`}
    <p class="err" id="authErr">${esc(authMsg)}</p>
    ${isForgot?`
      <div class="field"><label class="fl" for="authEmail">Email</label><input type="email" id="authEmail" autocomplete="email" placeholder="you@example.com"></div>
      <button class="btn wide" data-auth-forgot>Send reset link</button>
    `:`
      ${isSignup?`<div class="field"><label class="fl" for="authName">Name</label><input type="text" id="authName" autocomplete="name" placeholder="What should we call you?"></div>`:""}
      <div class="field"><label class="fl" for="authEmail">Email</label><input type="email" id="authEmail" autocomplete="email" placeholder="you@example.com"></div>
      <div class="field"><label class="fl" for="authPass">Password</label><input type="password" id="authPass" autocomplete="${isSignup?"new-password":"current-password"}" placeholder="••••••••"></div>
      <button class="btn wide" data-auth-submit="${mode}">${isSignup?"Create account":"Log in"}</button>
    `}
    <div class="auth-divider">or</div>
    <button class="btn sec wide" data-enter-app>Continue without account</button>
    <div class="auth-foot">
      ${isForgot?`<a data-route="login">Back to log in</a>`:isSignup?`Already have an account? <a data-route="login">Log in</a>`:`No account? <a data-route="signup">Sign up</a> · <a data-route="forgot">Forgot password</a>`}
    </div>
  </div></div>`;
}

function renderOnboard(){
  const step=onbStep;
  const prog=Array.from({length:ONB_TOTAL},(_,i)=>`<i class="${i<=step?"on":""}"></i>`).join("");
  let body="";
  if(step===0){
    body=`<div class="field"><label class="fl" for="onbName">What should we call you?</label><input type="text" id="onbName" value="${esc(S.profile.name||"")}" placeholder="Your name" autofocus></div>
      <div class="field"><label class="fl" for="onbCreed">A line you want to live by (optional)</label><input type="text" id="onbCreed" value="${esc(S.profile.creed||"")}" placeholder="I do hard things on purpose."></div>`;
  } else if(step===1){
    const t=S.profile.targets;
    body=`<p class="muted" style="margin-bottom:14px;font-size:14px">Set realistic daily targets. You can change these anytime in Setup.</p>
      <div class="grid2">
        <div class="field"><label class="fl">Sleep (hours)</label><input type="number" id="onbSleep" min="4" max="12" step="0.5" value="${t.sleep}"></div>
        <div class="field"><label class="fl">Deep work (hours)</label><input type="number" id="onbDeep" min="0" max="12" step="0.5" value="${t.deep}"></div>
        <div class="field"><label class="fl">Study (hours)</label><input type="number" id="onbStudy" min="0" max="12" step="0.5" value="${t.study}"></div>
        <div class="field"><label class="fl">Move (minutes)</label><input type="number" id="onbMove" min="0" max="180" step="5" value="${t.move}"></div>
      </div>`;
  } else if(step===2){
    body=`<p class="muted" style="margin-bottom:14px;font-size:14px">These are your non-negotiables. Check them off each day.</p>
      <div class="checks" id="onbCompList">${(S.profile.compulsory||[]).map((h,i)=>`<div class="item"><span class="txt">${esc(h)}</span><button class="iconbtn danger" data-onb-rm-comp="${i}" aria-label="Remove">${svg("x")}</button></div>`).join("")}</div>
      <div class="row" style="margin-top:12px"><input type="text" id="onbNewComp" placeholder="Add a compulsory habit" style="flex:1"><button class="btn sm" data-onb-add-comp>Add</button></div>`;
  } else {
    body=`<p class="muted" style="margin-bottom:14px;font-size:14px">You’re ready. Log sleep when you wake, pick one hard thing, and close the loop at night. Weekly review lives in Insights.</p>
      <div class="insight">Tip: protect a fixed wake time first. Everything else is easier when sleep is stable.</div>`;
  }
  return `<div class="onb-wrap"><div class="onb-card">
    <div class="logo-row" style="display:flex;align-items:center;gap:10px;margin-bottom:16px;font-size:16px">${logoSvg(24)}${wordmark()}</div>
    <div class="onb-prog">${prog}</div>
    <h1>${["About you","Daily targets","Non-negotiables","You’re set"][step]}</h1>
    <p class="onb-sub">${["A name and an optional creed.","Targets that feel ambitious but keepable.","A short list you actually intend to keep.","Start with today. Review on Sunday."][step]}</p>
    ${body}
    <div class="onb-actions">
      ${step>0?`<button class="btn sec" data-onb-back>Back</button>`:`<button class="btn sec" data-onb-skip>Skip for now</button>`}
      <button class="btn" data-onb-next>${step===ONB_TOTAL-1?"Open Daily Ops":"Continue"}</button>
    </div>
  </div></div>`;
}

function paintShell(){
  const landing=$("#shellLanding"), auth=$("#shellAuth"), onboard=$("#shellOnboard"), app=$("#app"), bnav=$("#bnav");
  const show=(el,on)=>{ if(el) el.hidden=!on; };
  show(landing, ROUTE==="landing");
  show(auth, ["login","signup","forgot"].includes(ROUTE));
  show(onboard, ROUTE==="onboard");
  show(app, ROUTE==="app");
  show(bnav, ROUTE==="app"); show($("#qaFab"), ROUTE==="app"); if(ROUTE!=="app") qaOpen(false);
  if(ROUTE==="landing") landing.innerHTML=renderLanding();
  else if(["login","signup","forgot"].includes(ROUTE)) auth.innerHTML=renderAuth(ROUTE);
  else if(ROUTE==="onboard") onboard.innerHTML=renderOnboard();
  else if(ROUTE==="app" && ready) render();
  document.title = ROUTE==="app" ? "Daily Ops" : ROUTE==="landing" ? "Daily Ops — Run your life like a system" : "Daily Ops";
}

/* ============================== render ============================== */
function qaOpen(on){ const m=$("#qaMenu"),f=$("#qaFab"); if(!m||!f) return; m.hidden=!on; f.setAttribute("aria-expanded",String(on)); if(on){ const b=m.querySelector("button"); if(b) b.focus(); } }
function qaRun(k){ qaOpen(false);
  const tab={task:"tasks",habit:"today",sleep:"sleep",mood:"mood",journal:"mind",goal:"plan",checkin:"today"}[k]; if(k==="goal") S.ptab="goals";
  setSelDate(todayKey()); go(tab);
  const focus={task:"#tTitle",journal:"#f-rvControl",goal:"#gTitle"}[k]||(k==="habit"?"[data-comp]":null);
  setTimeout(()=>{ const el=focus&&$(focus); if(el){ el.scrollIntoView({block:"center"}); el.focus({preventScroll:true}); } },60); }
document.addEventListener("click",e=>{ if(e.target.closest("#qaFab")){ qaOpen($("#qaMenu").hidden); return; }
  const q=e.target.closest("[data-qa]"); if(q){ qaRun(q.dataset.qa); return; } if(!e.target.closest("#qaMenu")) qaOpen(false); },true);
document.addEventListener("keydown",e=>{ if(e.key==="Escape"&&!$("#qaMenu").hidden){ qaOpen(false); $("#qaFab").focus(); } });
function render(){ setTimeout(()=>{ try{ paintStorageStatus(); }catch(e){} },0);
  if(ROUTE!=="app"){ paintShell(); return; }
  const map={today:tabToday, sleep:tabSleep, mood:tabMood, mind:tabMind, tasks:tabTasks, plan:tabPlan, insights:tabInsights, setup:tabSetup, more:tabMore};
  renderNav();
  $("#panels").innerHTML=(map[S.tab]||tabToday)();
  setTimeout(renderHeader,60);
  if(S.tab==="mind"){ TM.phase=-2; tmUI(); }
}
function go(tab){ S.tab=tab; render(); window.scrollTo({top:0}); }

/* ============================== events ============================== */
const STEP_MAX={sleep:24,deep:24,study:24,move:1440,still:1440,water:50};
const STEP_DEFS={sleep:.5,deep:.5,study:.5,move:5,still:5,water:1};
const STEP_UNIT={sleep:"h",deep:"h",study:"h",move:"min",still:"min",water:""};

function afterSleepTimes(){
  const t=selDay(), h=sleepHours(t.bed,t.wake);
  if(h!=null){ t.sleep=h; }
  paintSleep();
}

document.addEventListener("click", e=>{
  /* shell routing */
  const rt=e.target.closest("[data-route]");
  if(rt){ authMsg=""; setRoute(rt.dataset.route); return; }
  if(e.target.closest("[data-enter-app]")){ authMsg=""; enterApp(); return; }
  if(e.target.closest("[data-scroll-how]")){
    if(ROUTE!=="landing") setRoute("landing");
    setTimeout(()=>{ const el=document.getElementById("how"); if(el) el.scrollIntoView({behavior:"smooth"}); }, 50);
    return;
  }
  const authSub=e.target.closest("[data-auth-submit]");
  if(authSub){
    const mode=authSub.dataset.authSubmit;
    const email=($("#authEmail")||{}).value||"";
    const pass=($("#authPass")||{}).value||"";
    const name=($("#authName")||{}).value||"";
    if(!email.trim()||!email.includes("@")){ authMsg="Enter a valid email."; paintShell(); return; }
    if(pass.length<6){ authMsg="Password must be at least 6 characters."; paintShell(); return; }
    /* Phase A local account shell — stores identity on device. Cloud auth plugs in here later. */
    if(mode==="signup"){
      if(name.trim()) S.profile.name=name.trim();
      S.profile.email=email.trim().toLowerCase();
      touch("profile"); flush();
      Session.write({ entered:true, at:Date.now(), mode:"local", email:S.profile.email });
      onbStep=0; setRoute("onboard"); return;
    }
    if(mode==="login"){
      S.profile.email=email.trim().toLowerCase();
      if(!S.profile.name) S.profile.name=email.split("@")[0];
      touch("profile"); flush();
      Session.write({ entered:true, at:Date.now(), mode:"local", email:S.profile.email });
      if(!S.profile.onboarded){ onbStep=0; setRoute("onboard"); } else setRoute("app");
      return;
    }
  }
  if(e.target.closest("[data-auth-forgot]")){
    const email=($("#authEmail")||{}).value||"";
    if(!email.trim()||!email.includes("@")){ authMsg="Enter a valid email."; paintShell(); return; }
    authMsg=""; /* Phase A: no mailer yet */
    alert("Password reset will be available once cloud accounts are connected. For now, continue without an account — your data is already on this device.");
    setRoute("login"); return;
  }
  /* onboarding */
  if(e.target.closest("[data-onb-back]")){ onbStep=Math.max(0,onbStep-1); paintShell(); return; }
  if(e.target.closest("[data-onb-skip]")){
    S.profile.onboarded=true; touch("profile"); flush(); setRoute("app"); return;
  }
  if(e.target.closest("[data-onb-next]")){
    if(onbStep===0){
      const n=($("#onbName")||{}).value||"";
      const c=($("#onbCreed")||{}).value||"";
      if(n.trim()) S.profile.name=n.trim();
      if(c.trim()) S.profile.creed=c.trim();
      touch("profile");
    } else if(onbStep===1){
      const num=id=>Math.max(0, Number(($("#"+id)||{}).value)||0);
      S.profile.targets.sleep=num("onbSleep")||7.5;
      S.profile.targets.deep=num("onbDeep")||3;
      S.profile.targets.study=num("onbStudy")||2;
      S.profile.targets.move=num("onbMove")||40;
      touch("profile");
    } else if(onbStep===ONB_TOTAL-1){
      S.profile.onboarded=true; touch("profile"); flush(); setRoute("app"); return;
    }
    onbStep=Math.min(ONB_TOTAL-1, onbStep+1); flush(); paintShell(); return;
  }
  if(e.target.closest("[data-onb-add-comp]")){
    const v=($("#onbNewComp")||{}).value.trim();
    if(v){ S.profile.compulsory=S.profile.compulsory||[]; S.profile.compulsory.push(v); touch("profile"); paintShell(); }
    return;
  }
  const rmC=e.target.closest("[data-onb-rm-comp]");
  if(rmC){ S.profile.compulsory.splice(Number(rmC.dataset.onbRmComp),1); touch("profile"); paintShell(); return; }
  if(e.target.closest("[data-logout]")){
    Session.clear();
    setRoute("landing");
    return;
  }
  if(e.target.closest("[data-install-pwa]") && deferredInstall){
    deferredInstall.prompt();
    deferredInstall.userChoice.then(()=>{ deferredInstall=null; if(ROUTE==="app") render(); }).catch(()=>{});
    return;
  }

  const g=e.target.closest("[data-go]");
  if(g){ go(g.dataset.go); return; }

  if(e.target.closest("[data-date-prev]")){ shiftSelDate(-1); return; }
  if(e.target.closest("[data-date-next]")){ shiftSelDate(1); return; }
  if(e.target.closest("[data-date-today]")){ setSelDate(todayKey()); render(); return; }

  const st=e.target.closest("[data-step]");
  if(st){
    const id=st.dataset.step, dir=Number(st.dataset.dir), t=selDay();
    if(id.startsWith("drain::")){
      const name=id.slice(7), def=S.profile.drains.find(d=>d.name===name)||{step:1};
      t.drains[name]=Math.min(99,Math.max(0, r1((t.drains[name]||0)+dir*(def.step||1))));
      setText("v-"+id, t.drains[name]+(def.unit?" "+def.unit:""));
    } else {
      t[id]=Math.min(STEP_MAX[id]||99,Math.max(0, r1((t[id]||0)+dir*(STEP_DEFS[id]||1))));
      const unit=STEP_UNIT[id];
      setText("v-"+id, t[id]+(unit?" "+unit:""));
      const pb=document.getElementById("pb-"+id), tgt=S.profile.targets[id];
      if(pb&&tgt) pb.style.width=Math.min(100,Math.round(t[id]/tgt*100))+"%";
      if(id==="sleep") paintSleep();
      if(id==="still") setText("tmToday",t.still+" of "+(S.profile.targets.still||10)+" min today");
    }
    touch("day"); renderHeader(); return;
  }

  const sc=e.target.closest("[data-scale] button");
  if(sc){
    const field=sc.parentElement.dataset.scale, v=Number(sc.dataset.val), t=selDay();
    t[field]=(t[field]===v?0:v);
    sc.parentElement.querySelectorAll("button").forEach(b=>b.setAttribute("aria-pressed", String(Number(b.dataset.val)===t[field])));
    if(field==="sleepQ") paintSleep();
    touch("day"); renderHeader(); return;
  }

  const comp=e.target.closest("[data-comp]");
  if(comp){ const t=selDay(), n=comp.dataset.comp; t.compulsory[n]=!t.compulsory[n]; comp.setAttribute("aria-pressed", String(!!t.compulsory[n])); touch("day"); renderHeader(); return; }
  const avoid=e.target.closest("[data-avoid]");
  if(avoid){ const t=selDay(), n=avoid.dataset.avoid; t.notToDo[n]=!t.notToDo[n]; avoid.setAttribute("aria-pressed", String(!!t.notToDo[n])); touch("day"); renderHeader(); return; }
  const wind=e.target.closest("[data-wind]");
  if(wind){ const t=selDay(), n=wind.dataset.wind; t.windDown=t.windDown||{}; t.windDown[n]=!t.windDown[n]; wind.setAttribute("aria-pressed", String(!!t.windDown[n])); paintSleep(); touch("day"); renderHeader(); return; }
  const tag=e.target.closest("[data-tag]");
  if(tag){ const t=selDay(), n=tag.dataset.tag; t.tags=t.tags||[]; t.tags=t.tags.includes(n)?t.tags.filter(x=>x!==n):t.tags.concat(n); tag.setAttribute("aria-pressed", String(t.tags.includes(n))); touch("day"); return; }

  const self=e.target.closest("[data-toggle-self]");
  if(self){ self.setAttribute("aria-pressed", String(self.getAttribute("aria-pressed")!=="true")); return; }

  /* mind */
  const idea=e.target.closest("[data-hard-idea]");
  if(idea){ const t=selDay(); t.hard=idea.dataset.hardIdea; const inp=$("#hard"); if(inp) inp.value=t.hard; touch("day"); renderHeader(); return; }
  const hd=e.target.closest("[data-hard-done]");
  if(hd){ const t=selDay(); t.hardDone=!t.hardDone; hd.setAttribute("aria-pressed",String(t.hardDone)); setText("hardDoneTxt",t.hardDone?"Done — that's a rep":"Mark as done"); touch("day"); renderHeader(); return; }
  const td=e.target.closest("[data-tm-dur]");
  if(td){ if(TM.running||TM.left!==TM.dur) return; TM.dur=Number(td.dataset.tmDur)*60; TM.left=TM.dur; tmUI(); return; }
  const tmode=e.target.closest("[data-tm-mode]");
  if(tmode){ TM.mode=tmode.dataset.tmMode; TM.phase=-1; tmUI(); return; }
  if(e.target.id==="tmToggle"){ tmStart(); return; }
  if(e.target.id==="tmReset"){ tmReset(); return; }
  if(e.target.id==="tmLog"){ tmLogNow(); return; }
  if(e.target.id==="saveThought"){
    const s=$("#thS").value.trim(), th=$("#thT").value.trim(), b=$("#thB").value.trim();
    if(!th){ $("#thT").focus(); return; } if(!b){ $("#thB").focus(); return; }
    const t=selDay(); t.thoughts=t.thoughts||[]; t.thoughts.push({ id:"r"+Date.now().toString(36), s, t:th, b });
    touch("day"); flush(); render(); return;
  }
  const thd=e.target.closest("[data-th-del]");
  if(thd){
    const [k,id]=thd.dataset.thDel.split("|");
    confirmDelete("Delete this reframe?","The thought and its reframe will be removed. This action cannot be undone.").then(ok=>{
      if(!ok) return; const d=day(k); if(d){ d.thoughts=(d.thoughts||[]).filter(x=>x.id!==id); persist(()=>store.saveDay(k,d)); render(); }
    });
    return;
  }
  if(e.target.closest("[data-pall]")){ S.pAll=true; render(); return; }
  const pc=e.target.closest("[data-pcat]");
  if(pc){ S.pcat=pc.dataset.pcat; render(); return; }
  const tr=e.target.closest("[data-try]");
  if(tr){ const i=Number(tr.dataset.try); S.profile.trying=S.profile.trying||[]; S.profile.trying=S.profile.trying.includes(i)?S.profile.trying.filter(x=>x!==i):S.profile.trying.concat(i); touch("profile"); flush(); render(); return; }

  /* tasks */
  const addTask=(o)=>{ const t=Object.assign({ id:uid("t"), done:false, focus:false, subject:"", est:0 }, o); S.tasks.push(t); persist(()=>saveTaskSafe(t)); render(); };
  if(e.target.id==="qAdd"){ const title=$("#qTitle").value.trim(); if(!title){ $("#qTitle").focus(); return; } addTask({ title, type:"personal", due:S.selDate, focus:isSelToday() }); return; }
  if(e.target.id==="addTask"){
    const title=$("#tTitle").value.trim(); if(!title){ $("#tTitle").focus(); return; }
    addTask({ title, type:$("#tType").value, subject:$("#tSubject").value.trim(), due:$("#tDue").value, est:Number($("#tEst").value)||0, focus:$("#tFocus").getAttribute("aria-pressed")==="true" }); return;
  }
  const tt=e.target.closest("[data-task-toggle]");
  if(tt){ const t=S.tasks.find(x=>x.id===tt.dataset.taskToggle); if(t){ t.done=!t.done; t.doneAt=t.done?todayKey():""; persist(()=>saveTaskSafe(t)); render(); } return; }
  const tf=e.target.closest("[data-task-focus]");
  if(tf){ const t=S.tasks.find(x=>x.id===tf.dataset.taskFocus); if(t){ t.focus=!t.focus; persist(()=>saveTaskSafe(t)); render(); } return; }
  const tdel=e.target.closest("[data-task-del]");
  if(tdel){
    const id=tdel.dataset.taskDel, task=S.tasks.find(x=>x.id===id);
    confirmDelete("Delete task?", task?`"${task.title}" will be removed. This action cannot be undone.`:undefined).then(ok=>{
      if(!ok) return; S.tasks=S.tasks.filter(x=>x.id!==id); persist(()=>store.delTask(id)); render();
    });
    return;
  }
  const tfl=e.target.closest("[data-tfilter]");
  if(tfl){ S.tfilter=tfl.dataset.tfilter; render(); return; }

  /* plan */
  const pt=e.target.closest("[data-ptab]");
  if(pt){ S.ptab=pt.dataset.ptab; render(); return; }
  if(e.target.id==="addGoal"){
    const title=$("#gTitle").value.trim(); if(!title){ $("#gTitle").focus(); return; }
    const target=$("#gTarget").value; if(!target){ $("#gTarget").focus(); return; }
    const startV=$("#gStart").value||todayKey(); if(target<startV){ const er=$("#gErr"); if(er) er.textContent="The target date must be on or after the start date."; $("#gTarget").focus(); return; }
    const gl={ id:uid("g"), title, start:startV, target, notes:$("#gNotes").value.trim(), done:false };
    S.goals.push(gl); persist(()=>saveGoalSafe(gl)); render(); return;
  }
  const gd=e.target.closest("[data-goal-done]");
  if(gd){ const gl=S.goals.find(x=>x.id===gd.dataset.goalDone); if(gl){ gl.done=!gl.done; persist(()=>saveGoalSafe(gl)); render(); } return; }
  const gx=e.target.closest("[data-goal-del]");
  if(gx){
    const id=gx.dataset.goalDel, gl=S.goals.find(x=>x.id===id);
    confirmDelete("Delete goal?", gl?`"${gl.title}" will be removed. This action cannot be undone.`:undefined).then(ok=>{
      if(!ok) return; S.goals=S.goals.filter(x=>x.id!==id); persist(()=>store.delGoal(id)); render();
    });
    return;
  }
  const cd=e.target.closest("[data-cal-day]");
  if(cd){ S.calSel = S.calSel===cd.dataset.calDay ? null : cd.dataset.calDay; render(); return; }
  if(e.target.closest("[data-cal-prev]")){ S.calMonth=new Date(S.calMonth.getFullYear(), S.calMonth.getMonth()-1, 1); S.calSel=null; render(); return; }
  if(e.target.closest("[data-cal-next]")){ S.calMonth=new Date(S.calMonth.getFullYear(), S.calMonth.getMonth()+1, 1); S.calSel=null; render(); return; }
  const dowBtn=e.target.closest("[data-dow]");
  if(dowBtn){ S.dow=dowBtn.dataset.dow; render(); return; }
  if(e.target.id==="addSlot"){
    const what=$("#slWhat").value.trim(); if(!what){ $("#slWhat").focus(); return; }
    S.profile.routine[S.dow]=S.profile.routine[S.dow]||[];
    S.profile.routine[S.dow].push({ t:$("#slTime").value, what, tag:$("#slTag").value });
    touch("profile"); flush(); render(); return;
  }
  const sd=e.target.closest("[data-slot-del]");
  if(sd){
    const blk=(S.profile.routine[S.dow]||[])[Number(sd.dataset.slotDel)]; if(!blk) return;
    confirmDelete("Remove this block?",`"${blk.what}" at ${blk.t} will be removed from ${DOW_LABEL[S.dow]}.`).then(ok=>{
      if(!ok) return; const L=S.profile.routine[S.dow]||[], j=L.indexOf(blk); if(j>=0) L.splice(j,1); touch("profile"); flush(); render();
    });
    return;
  }
  if(e.target.closest("[data-copy-mon]")){ if(S.dow==="mon") return; openModal({title:"Replace this day’s schedule?",body:`${DOW_LABEL[S.dow]}’s blocks will be replaced by Monday’s.`,confirmLabel:"Replace",cancelLabel:"Cancel",danger:true}).then(ok=>{ if(!ok) return; S.profile.routine[S.dow]=clone(S.profile.routine.mon||[]); touch("profile"); flush(); render(); }); return; }
  if(e.target.closest("[data-add-mind]")){
    DOWS.forEach(d=>{ const r=S.profile.routine[d]=S.profile.routine[d]||[];
      r.push({ t:d==="sat"?"08:15":d==="sun"?"08:45":"06:50", what:"Stillness — 10 minutes", tag:"mind" });
      r.push({ t:"22:00", what:"Evening review", tag:"mind" }); });
    touch("profile"); flush(); render(); return;
  }

  /* setup */
  const addList=(inputId,key)=>{ const v=$("#"+inputId).value.trim(); if(!v) return; S.profile[key]=S.profile[key]||[]; if(S.profile[key].some(x=>x.toLowerCase()===v.toLowerCase())){ showToast("That is already on the list",3000); $("#"+inputId).focus(); return; } S.profile[key].push(v); touch("profile"); flush(); render(); };
  if(e.target.id==="addComp"){ addList("newComp","compulsory"); return; }
  if(e.target.id==="addAvoid"){ addList("newAvoid","notToDo"); return; }
  if(e.target.id==="addWind"){ addList("newWind","windDown"); return; }
  const cdel=e.target.closest("[data-comp-del]");
  if(cdel){ const i=Number(cdel.dataset.compDel); confirmDelete("Remove this non-negotiable?",`"${S.profile.compulsory[i]}" will be removed from your list.`).then(ok=>{ if(!ok) return; S.profile.compulsory.splice(i,1); touch("profile"); flush(); render(); }); return; }
  const adel=e.target.closest("[data-avoid-del]");
  if(adel){ const i=Number(adel.dataset.avoidDel); confirmDelete("Remove this item?",`"${S.profile.notToDo[i]}" will be removed from your avoid-list.`).then(ok=>{ if(!ok) return; S.profile.notToDo.splice(i,1); touch("profile"); flush(); render(); }); return; }
  const wdel=e.target.closest("[data-wind-del]");
  if(wdel){ const i=Number(wdel.dataset.windDel); confirmDelete("Remove this step?",`"${S.profile.windDown[i]}" will be removed from your wind-down list.`).then(ok=>{ if(!ok) return; S.profile.windDown.splice(i,1); touch("profile"); flush(); render(); }); return; }
  if(e.target.id==="addDrain"){
    const n=$("#newDrain").value.trim(); if(!n) return; if(S.profile.drains.some(x=>x.name.toLowerCase()===n.toLowerCase())){ showToast("That drain is already tracked",3000); return; }
    const unit=$("#newDrainUnit").value.trim();
    S.profile.drains.push({ name:n, unit, step: unit.toLowerCase().includes("hr")?0.5:1, cap:Number($("#newDrainCap").value)||0 });
    touch("profile"); flush(); render(); return;
  }
  const ddel=e.target.closest("[data-drain-del]");
  if(ddel){ const i=Number(ddel.dataset.drainDel); confirmDelete("Remove this drain?",`"${S.profile.drains[i].name}" will be removed from your list.`).then(ok=>{ if(!ok) return; S.profile.drains.splice(i,1); touch("profile"); flush(); render(); }); return; }
  if(e.target.id==="saveTargets"){
    const spec=[["tgSleep","sleep",24],["tgDeep","deep",24],["tgStudy","study",24],["tgMove","move",1440],["tgStill","still",1440],["tgWater","water",99]];
    const vals={}; let bad=null;
    spec.forEach(([id,k,max])=>{ const raw=$("#"+id).value, n=raw===""?NaN:Number(raw); if(!(n>=0&&n<=max)&&!bad) bad=[id,max]; vals[k]=n; });
    const er=$("#tgErr");
    if(bad){ if(er) er.textContent="Enter a number from 0 to "+bad[1]+"."; $("#"+bad[0]).focus(); return; }
    if(er) er.textContent="";
    S.profile.targets=vals; touch("profile"); flush(); renderHeader(); showToast("Targets saved",2500); return;
  }
  const nt=e.target.closest("[data-notif-toggle]");
  if(nt){
    const key=nt.dataset.notifToggle;
    S.profile.notifications[key]=S.profile.notifications[key]||{on:false,time:"09:00"};
    S.profile.notifications[key].on=!S.profile.notifications[key].on;
    touch("profile"); flush(); render(); return;
  }
  if(e.target.id==="requestNotifPerm"){
    if(!("Notification" in window)){ alert("Notifications are not supported in this browser."); return; }
    Notification.requestPermission().then(p=>{
      if(p==="granted") setSaveStatus("saved");
      else alert("Permission was not granted. You can enable it later in browser settings.");
    });
    return;
  }
  if(e.target.id==="exportData"||e.target.closest("[data-banner-export]")){ exportBackup(); return; }
  if(e.target.id==="importData"){
    const inp=$("#importFile");
    if(inp){ inp.value=""; inp.click(); }
    return;
  }
  const rr=e.target.closest("[data-recovery-restore]");
  if(rr){
    const idx=Number(rr.dataset.recoveryRestore);
    openModal({ title:"Restore this snapshot?", body:"Current data on this device will be replaced by the snapshot. Export a backup first if you are unsure.", confirmLabel:"Restore", cancelLabel:"Cancel", danger:true }).then(ok=>{
      if(!ok) return;
      recoveryRestore(idx).then(good=>{ if(good) location.reload(); else alert("Restore verification failed. Your previous data was snapshotted first."); }).catch(err=>alert("Restore failed, current data untouched: "+(err&&err.message||err)));
    });
    return;
  }
});

document.getElementById("importFile")?.addEventListener("change", async e=>{
  const file=e.target.files&&e.target.files[0];
  if(!file) return;
  let touched=false;
  try{
    let data; try{ data=JSON.parse(await file.text()); }catch(_){ throw new Error("File is not valid JSON"); }
    validateBackup(data);
    const hasProfile=isObj(data.profile);
    const incoming={ profile:hasProfile?migrateProfile(data.profile):clone(S.profile), days:{}, tasks:cleanList(data.tasks,sanitizeTask), goals:cleanList(data.goals,sanitizeGoal) };
    Object.keys(data.days||{}).forEach(k=>{ incoming.days[k]=normDay(data.days[k],k); });
    const ok=await openModal({ title:"Import this backup?", body:`It contains ${Object.keys(incoming.days).length} days, ${incoming.tasks.length} tasks, ${incoming.goals.length} goals. You currently have ${Object.keys(savedDays()).length} days, ${S.tasks.length} tasks, ${S.goals.length} goals, and they will be replaced. ${hasProfile?"":"The file has no settings, so your current settings are kept. "}A recovery snapshot is saved first, and the import is rolled back automatically if it can’t be verified.`, confirmLabel:"Import", cancelLabel:"Cancel", danger:true });
    if(!ok) return;
    const prev={ profile:clone(S.profile), days:clone(S.days), tasks:clone(S.tasks), goals:clone(S.goals) };
    await snapshotNow("before-import");
    touched=true;
    let good=false; try{ good=await replaceAll(incoming,prev); }catch(_){ good=false; }
    if(!good){
      let back=false; try{ back=await replaceAll(prev,incoming); }catch(_){}
      if(back) touched=false;
      throw new Error(back?"The imported data could not be verified, so it was rolled back. Nothing changed.":"The imported data could not be verified and the automatic rollback failed. Restore the “before-import” snapshot in Setup.");
    }
    pendingDays=new Set(); dirtyProfile=false; clearTimeout(saveTimer);
    S.profile=incoming.profile; S.days=incoming.days; S.tasks=incoming.tasks; S.goals=incoming.goals;
    if(!S.days[todayKey()]) S.days[todayKey()]=blankDay();
    journalWrite(); markBackup(); showToast("Backup imported",3000); render();
  }catch(err){
    alert((touched?"":"Import cancelled, your current data is untouched.\n")+(err&&err.message||err));
  }
});

document.addEventListener("input", e=>{
  const f=e.target.closest("[data-field]");
  if(f){
    const t=selDay(), k=f.dataset.field; t[k]=f.value;
    if(k==="bed"||k==="wake") afterSleepTimes();
    touch("day"); renderHeader(); return;
  }
  const pf=e.target.closest("[data-pfield]");
  if(pf){ S.profile[pf.dataset.pfield]=pf.value; touch("profile"); }
});
document.addEventListener("change", e=>{
  if(e.target.id==="selDatePick"){ const v=e.target.value; if(v){ setSelDate(v); render(); } }
  const nt=e.target.closest("[data-notif-time]");
  if(nt){
    const key=nt.dataset.notifTime;
    S.profile.notifications[key]=S.profile.notifications[key]||{on:false,time:"09:00"};
    S.profile.notifications[key].time=nt.value||"09:00";
    touch("profile"); flush();
  }
});
document.addEventListener("keydown", e=>{
  if(e.key==="Enter"&&!e.shiftKey&&!e.isComposing){
    const id=e.target.dataset&&e.target.dataset.enter;
    if(id&&e.target.tagName==="INPUT"){ e.preventDefault(); const b=document.getElementById(id); if(b) b.click(); return; }
  }
  if((e.key==="ArrowLeft"||e.key==="ArrowRight") && e.target.closest(".datenav")){
    e.preventDefault(); shiftSelDate(e.key==="ArrowLeft"?-1:1);
  }
  const mw=$("#modalwrap");
  if(mw && !mw.hidden){
    if(e.key==="Escape"){ closeModal(false); return; }
    if(e.key==="Tab"){
      const f=[$("#modalCancel"),$("#modalConfirm")].filter(Boolean);
      if(f.length){
        e.preventDefault();
        const idx=f.indexOf(document.activeElement);
        f[e.shiftKey ? (idx<=0?f.length-1:idx-1) : (idx===f.length-1?0:idx+1)].focus();
      }
    }
  }
});

/* ============================== reminders ============================== */
const REM_LABEL={dailyLog:["Evening log","time to log your day."],deepWork:["Deep work","start your deep work block."],nightReview:["Night review","two minutes to review the day."],routine:["Morning routine","check today’s routine."]};
const LS_REMFIRED="dailyops.remfired.v1";
function checkReminders(){
  if(!ready||!S.profile) return;
  const now=new Date(), nowM=now.getHours()*60+now.getMinutes(), tk=todayKey();
  let fired; try{ fired=JSON.parse(localStorage.getItem(LS_REMFIRED)||"{}"); }catch(e){ fired={}; }
  Object.keys(REM_LABEL).forEach(key=>{
    const n=(S.profile.notifications||{})[key]; if(!n||!n.on) return;
    const m=toMin(n.time); if(m==null) return;
    const late=nowM-m; if(late<0||late>10||fired[key]===tk) return;   // due now, or up to 10 min ago (timer jitter, tab just woke)
    fired[key]=tk; try{ localStorage.setItem(LS_REMFIRED,JSON.stringify(fired)); }catch(e){}
    const [title,body]=REM_LABEL[key];
    try{ if("Notification" in window && Notification.permission==="granted") new Notification("Daily Ops — "+title,{body,tag:"dailyops-"+key}); }catch(e){}
    showToast(title+": "+body,8000);
  });
}
setInterval(checkReminders,20000);

/* ============================== PWA (manifest + service worker + install) ============================== */
let deferredInstall=null, swSupported="serviceWorker" in navigator;
function setupManifest(){
  try{
    const manifest={
      name:"Daily Ops", short_name:"Daily Ops",
      description:"A personal operating system for habits, health, focus, goals and daily execution.",
      start_url:"./#/app", scope:".", display:"standalone", orientation:"any",
      background_color:"#0B0B0B", theme_color:"#D5FF40",
      icons:[
        { src:APP_ICONS.i192, sizes:"192x192", type:"image/png", purpose:"any" },
        { src:APP_ICONS.i512, sizes:"512x512", type:"image/png", purpose:"any" },
        { src:APP_ICONS.mask, sizes:"512x512", type:"image/png", purpose:"maskable" }
      ],
      categories:["productivity","lifestyle","health"]
    };
    const blob=new Blob([JSON.stringify(manifest)],{type:"application/manifest+json"});
    const link=document.createElement("link"); link.rel="manifest"; link.href=/^https?:$/.test(location.protocol)?"manifest.webmanifest":URL.createObjectURL(blob);
    document.head.appendChild(link);
  }catch(e){}
}
/* App icons (generated from the Daily Ops mark): lime tile for "any", full-bleed + safe-zone padding for "maskable". */
function registerServiceWorker(){
  /* Service workers must be real files on http(s); sw.js ships next to this page. Without it the app still runs, just not offline-first. */
  if(!swSupported || !/^https?:$/.test(location.protocol)) return;
  navigator.serviceWorker.register("sw.js").catch(()=>{});
}
window.addEventListener("beforeinstallprompt", e=>{ e.preventDefault(); deferredInstall=e; if(ROUTE==="app") render(); });
window.addEventListener("appinstalled", ()=>{ deferredInstall=null; if(ROUTE==="app") render(); });
window.addEventListener("hashchange", ()=>{
  const r=routeFromHash();
  if(r!==ROUTE){
    if(r==="app" && !Session.isActive()){ setRoute("landing"); return; }
    ROUTE=r; paintShell();
  }
});

/* ============================== schema migration ============================== */
/* Profiles keep advancing shape (habits -> compulsory, then notifications, ...).
   Migrations run in order and never drop data they don't understand. */
function migrateProfile(loaded){
  const L=isObj(loaded)?loaded:{};
  const p=Object.assign(clone(DEFAULT_PROFILE), L);      // keep every key we don't understand
  if(!Array.isArray(L.compulsory) && Array.isArray(L.habits)) p.compulsory=L.habits;   // oldest schema
  p.name=str(p.name,40); p.creed=str(p.creed,90); p.weekFocus=str(p.weekFocus,140); p.email=str(p.email,200);
  p.compulsory=Array.isArray(L.compulsory)||Array.isArray(L.habits)?strList(p.compulsory):clone(DEFAULT_PROFILE.compulsory);
  p.notToDo=Array.isArray(L.notToDo)?strList(p.notToDo):clone(DEFAULT_PROFILE.notToDo);
  p.windDown=Array.isArray(L.windDown)?strList(p.windDown):clone(DEFAULT_PROFILE.windDown);
  const dr=Array.isArray(L.drains)?L.drains:clone(DEFAULT_PROFILE.drains), seen=new Set();
  p.drains=dr.filter(d=>isObj(d)&&typeof d.name==="string"&&d.name.trim()&&!seen.has(d.name)&&seen.add(d.name)).map(d=>({name:d.name.slice(0,60),unit:str(d.unit,12),step:num(d.step,1,0.1,10),cap:num(d.cap,0,0,99)}));
  const T=DEFAULT_PROFILE.targets, tg=isObj(L.targets)?L.targets:{};
  p.targets={ sleep:num(tg.sleep,T.sleep,0,24), deep:num(tg.deep,T.deep,0,24), study:num(tg.study,T.study,0,24), move:num(tg.move,T.move,0,1440), still:num(tg.still,T.still,0,1440), water:num(tg.water,T.water,0,99) };
  const R=isObj(L.routine)?L.routine:{}; p.routine={};
  DOWS.forEach(dw=>{ const src=Array.isArray(R[dw])?R[dw]:clone(DEFAULT_PROFILE.routine[dw]);
    p.routine[dw]=src.filter(x=>isObj(x)&&typeof x.what==="string").map(x=>({t:normT(x.t),what:x.what.slice(0,120),tag:str(x.tag,20)})); });
  p.trying=(Array.isArray(p.trying)?p.trying:[]).filter(Number.isInteger);
  const N=DEFAULT_PROFILE.notifications, nn=isObj(L.notifications)?L.notifications:{}; p.notifications={};
  Object.keys(N).forEach(k=>{ const x=isObj(nn[k])?nn[k]:{}; p.notifications[k]={on:!!x.on,time:normT(x.time)||N[k].time}; });
  p.onboarded = L.onboarded!=null ? !!L.onboarded : !!p.name.trim();
  p.schemaVersion=SCHEMA_VERSION;
  return p;
}

/* ============================== boot ============================== */
(async function boot(){
  setupManifest();
  registerServiceWorker();
  S.profile=clone(DEFAULT_PROFILE);

  /* Initial route */
  const hashRoute=routeFromHash();
  if(["login","signup","forgot","onboard"].includes(hashRoute)) ROUTE=hashRoute;
  else if(hashRoute==="app" && Session.isActive()) ROUTE="app";
  else if(Session.isActive() && (hashRoute==="landing" || !location.hash || location.hash==="#/" || location.hash==="#")) ROUTE="app";
  else ROUTE="landing";
  paintShell();

  if(window.claude && typeof window.claude.use==="function"){
    try{
      const [db,user]=await Promise.all([claude.use("db"), claude.use("user")]);
      if(db && user){ const id=await user.id(); if(id){ DB=db; UID=id; } }
    }catch(e){ Health.lastError=String(e&&e.message||e); }
  }

  let loaded;
  try{ loaded=await store.loadAll(); }
  catch(e){
    Health.mode="degraded"; Health.bootFailed=true; Health.lastError=String(e&&e.message||e);
    const raw=lsRead(); loaded={ profile:raw.profile||{}, days:raw.days||{}, tasks:raw.tasks||[], goals:raw.goals||[] };
  }

  try{
    S.profile=migrateProfile(loaded.profile);
    S.days={};
    Object.keys(loaded.days||{}).filter(isDateKey).forEach(k=>{ S.days[k]=normDay(loaded.days[k],k); });
    S.tasks=cleanList(loaded.tasks,sanitizeTask);
    S.goals=cleanList(loaded.goals,sanitizeGoal);
  }catch(e){
    Health.lastError="Couldn't read saved data: "+String(e&&e.message||e);
    recoverySnapshot("load-error");
  }
  if(!S.days[todayKey()]) S.days[todayKey()]=blankDay();
  applyJournal();
  ready=true;
  if(pendingDays.size||dirtyProfile) scheduleFlush();
  try{ navigator.storage&&navigator.storage.persist&&navigator.storage.persist(); }catch(e){}
  await refreshSnaps(); await outboxCount();
  if(!SNAPS.length || Date.now()-SNAPS[0].at>864e5) snapshotNow("daily-auto").catch(()=>{});
  drainOutbox();
  if(Health.mode==="cloud" && Health.lastError){ Health.mode="degraded"; }

  /* If session says app but profile never onboarded, send to onboard once */
  if(ROUTE==="app" && Session.isActive() && !S.profile.onboarded && !S.profile.name){
    onbStep=0; ROUTE="onboard";
  }
  paintShell(); paintBanner();
  const sp=$("#splash"); if(sp){ sp.style.opacity=0; setTimeout(()=>sp.remove(),260); }
})();