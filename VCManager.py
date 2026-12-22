# VC Manager for Nighty
# Authors: @rico, @snowy, @factz
# Voice controls, session data, and multi-token account management for Nighty

@nightyScript(
    name="VC Manager v5.3.3",
    author="@rico, @snowy, @factz",
    description="Manage voice connections, alt accounts, watchlist, channel sniper, analytics, and presets.",
    usage="/vc <join|load|leave|mute|deafen|stream|camera|alts|lock|follow|watch|snipe|timer|preset|list|history|status|stats|analytics|settings|help>"
)
def vc_manager_farm_script():
    """
    VC MANAGER
    ----------
    Voice-channel controls, session history, automation, and multi-account
    gateway connections for Nighty.

    SLASH COMMANDS:
    /vc join <channel>        - Join a voice channel by ID or name (with autocomplete)
    /vc load <channel_id>     - Join with mute, deafen, stream, and camera enabled
    /vc leave                 - Leave the managed voice channel
    /vc mute <state>          - Enable or disable microphone mute
    /vc deafen <state>        - Enable or disable audio deafen
    /vc stream <state>        - Enable or disable screen share
    /vc camera <state>        - Enable or disable camera video
    /vc alts <action>         - View, join, leave, or reconnect managed alt accounts
    /vc lock <state>          - Enable or disable channel lock (anti-move)
    /vc follow [user_id]      - Follow a user between voice channels, or disable follow
    /vc timer <minutes>       - Set or clear the disconnect timer (0-120 minutes)
    /vc preset <action>       - Save, load, list, or delete quick voice presets
    /vc list                  - List current channel participants
    /vc history [page]        - Browse saved sessions with buttons
    /vc status                - Show the managed connection state
    /vc stats                 - Show tracked voice usage statistics
    /vc settings              - View or update slash-response settings
    /vc help                  - Show the command list

    DEPENDENCIES:
    - aiohttp (normally bundled with Nighty; install with: pip install aiohttp)
    - Slash commands use Nighty's native slashCommand API.

    NOTES:
    - Slash responses use Discord Components V2 and the active Nighty V2 theme.
    - Slash controls accept commands from the Nighty account owner only.
    - VC Manager tracks voice sessions opened through this script. Normal Discord
      calls do not change the manager panel.
    - Secondary tokens stay in Nighty's local scripts JSON directory. Keep that
      directory private.
    - Alt Auto-Reconnect controls whether managed accounts recover from gateway
      drops, heartbeat timeouts, and voice disconnects.
    """

    # Keep imports inside the Nighty entry point. Nighty gives scripts separate
    # global and local namespaces, which can hide module imports from callbacks.
    import asyncio
    import base64
    import copy
    import csv
    import functools
    import inspect
    import json
    import math
    import os
    import random
    import re
    import shutil
    import threading
    import time
    import uuid
    from datetime import datetime, timedelta
    from pathlib import Path
    from typing import Literal, Optional
    from urllib.parse import quote, urlparse

    try:
        import aiohttp
    except ImportError:
        print(
            "[VC Manager] This script requires aiohttp with Python 3.14 support. Install it with: pip install aiohttp",
            type_="ERROR",
        )
        return

    SCRIPT_VERSION = "5.3.3"
    PROJECT_URL = "https://github.com/aboveproof/Nighty-VC-Manager"
    VERSION_SOURCE_URL = (
        "https://raw.githubusercontent.com/aboveproof/Nighty-VC-Manager/main/VCManager.py"
    )

    # Nighty replaces scripts in the same Python process. Mark the previous load
    # closed and cancel its tasks so old timers and gateway loops stop immediately.
    runtime_key = "_vc_manager_runtime"
    previous_runtime = getattr(bot, runtime_key, None)
    previous_token_clients = []
    previous_token_states = {}
    previous_managed_target = None
    previous_connection_start_time = None
    previous_participant_sessions = {}
    if isinstance(previous_runtime, dict):
        previous_runtime["closed"] = True
        previous_clients_by_id = previous_runtime.get("token_clients", {})
        if isinstance(previous_clients_by_id, dict):
            previous_token_clients = list(previous_clients_by_id.values())
            for previous_id, previous_client in previous_clients_by_id.items():
                previous_channel_id = getattr(previous_client, "desired_channel_id", None) or getattr(previous_client, "current_channel_id", None)
                previous_guild_id = getattr(previous_client, "desired_guild_id", None) or getattr(previous_client, "current_guild_id", None)
                if previous_channel_id and previous_guild_id:
                    previous_token_states[str(previous_id)] = {
                        "guild_id": str(previous_guild_id),
                        "channel_id": str(previous_channel_id),
                        "muted": bool(getattr(previous_client, "is_muted", False)),
                        "deafened": bool(getattr(previous_client, "is_deafened", False)),
                        "streaming": bool(getattr(previous_client, "desired_streaming", False)),
                        "camera_on": bool(getattr(previous_client, "is_camera_on", False)),
                        "session_started_at": getattr(previous_client, "voice_session_started_at", None),
                        "session_guild_id": getattr(previous_client, "voice_session_guild_id", None),
                        "session_channel_id": getattr(previous_client, "voice_session_channel_id", None),
                    }
        saved_target = previous_runtime.get("managed_target")
        if isinstance(saved_target, dict):
            previous_managed_target = dict(saved_target)
        saved_start_time = previous_runtime.get("connection_start_time")
        if isinstance(saved_start_time, datetime):
            previous_connection_start_time = saved_start_time
        saved_participant_sessions = previous_runtime.get("participant_sessions")
        if isinstance(saved_participant_sessions, dict):
            previous_participant_sessions = dict(saved_participant_sessions)
        for event_name, previous_listener in previous_runtime.get("listeners", ()):
            try:
                bot.remove_listener(previous_listener, event_name)
            except Exception as e:
                print(f"[VC Manager] Could not remove a stale {event_name} listener: {e}", type_="ERROR")
        for previous_task in list(previous_runtime.get("tasks", ())):
            try:
                if previous_task and not previous_task.done():
                    previous_loop = previous_task.get_loop() if hasattr(previous_task, "get_loop") else None
                    if previous_loop and previous_loop.is_running():
                        previous_loop.call_soon_threadsafe(previous_task.cancel)
                    else:
                        previous_task.cancel()
            except Exception as e:
                print(f"[VC Manager] Could not stop a stale task: {e}", type_="ERROR")

    # Remove listeners left by builds that predate runtime listener tracking.
    # discord.py stores @bot.listen handlers in extra_events.
    legacy_listener_names = {
        "on_voice_state_update": "handle_voice_state_update",
        "on_ready": "handle_bot_ready",
    }
    extra_events = getattr(bot, "extra_events", {})
    if isinstance(extra_events, dict):
        for event_name, function_name in legacy_listener_names.items():
            for old_listener in list(extra_events.get(event_name, ())):
                listener_qualname = getattr(old_listener, "__qualname__", "")
                if (
                    getattr(old_listener, "__name__", "") == function_name
                    and "vc_manager_farm_script.<locals>" in listener_qualname
                ):
                    try:
                        bot.remove_listener(old_listener, event_name)
                    except Exception as e:
                        print(f"[VC Manager] Could not remove legacy {event_name} listener: {e}", type_="ERROR")

    runtime_state = {
        "closed": False,
        "tasks": set(),
        "token_clients": {},
        "managed_target": previous_managed_target,
        "connection_start_time": previous_connection_start_time,
        "participant_sessions": previous_participant_sessions,
        "listeners": [],
        "backed_up_files": set(),
        "profile_effect_assets": {},
        "generation": uuid.uuid4().hex
    }
    setattr(bot, runtime_key, runtime_state)

    # Older releases did not track runtime tasks. Capture their tasks before
    # this load creates new work, then queue cancellation on the bot loop.
    legacy_task_names = {
        "live_timer_ticker", "startup_sync", "timer", "reconnect_later",
        "_gateway_loop", "_heartbeat", "gateway_watchdog"
    }
    try:
        bot_loop = getattr(bot, "loop", None)
    except Exception as e:
        bot_loop = None
        print(f"[VC Manager] Bot loop is not ready during cleanup: {e}", type_="ERROR")
    if bot_loop:
        try:
            legacy_tasks = list(asyncio.all_tasks(bot_loop))
        except Exception:
            legacy_tasks = []
        for legacy_task in legacy_tasks:
            try:
                coroutine = legacy_task.get_coro()
                qualname = getattr(coroutine, "__qualname__", "")
                task_name = qualname.rsplit(".", 1)[-1]
                if "vc_manager_farm_script.<locals>" in qualname and task_name in legacy_task_names:
                    if bot_loop.is_running():
                        bot_loop.call_soon_threadsafe(legacy_task.cancel)
                    else:
                        legacy_task.cancel()
            except Exception as e:
                print(f"[VC Manager] Could not stop a legacy task: {e}", type_="ERROR")

    # ==================== NIGHTYKIT INTEGRATION CORE ====================
    # NightyKit by rzxu (v4 hardened: bridge wait, body guard, reload-safe task routing)
    import asyncio as nk_asyncio
    import html as nk_html
    import inspect as nk_inspect
    import json as nk_json

    NK_V = 15
    NK = getattr(UI, "_nk", None)
    if not isinstance(NK, dict) or not isinstance(NK.get("views"), dict):
        NK = {"views": {}, "on": {}, "sid": [None]}
        UI._nk = NK
    NK["views"].pop("vc_dashboard", None)
    NK["on"].pop("vc_dashboard", None)
    for _old_pop in ("vc_channel_pop", "vc_logs_pop", "vc_analytics_pop", "vc_profile_pop", "vc_update_pop"):
        NK["on"].pop(_old_pop, None)

    NK_JS = r'''(function(){
var V=15,MARK='\u2063nk:';
if(window.NK&&window.NK.v>=V)return;
var old=window.NK,NK={v:V,specs:(old&&old.specs)||{},hosts:new Map(),pops:{},closers:new Set(),lastState:(old&&old.lastState)||null,_reqAt:0,closeAllMenus:function(except){NK.closers.forEach(function(fn){if(fn!==except)try{fn()}catch(e){}})}};
if(old){try{old.obs&&old.obs.disconnect();old.hosts&&old.hosts.forEach(function(h,p){h.remove();p.removeAttribute('data-nk-p')});document.querySelectorAll('[data-nk-flex-row],[data-nk-wrap],[data-nk-w],[data-nk-row],[data-nk-scroll],[data-nk-card]').forEach(function(el){el.removeAttribute('data-nk-flex-row');el.removeAttribute('data-nk-wrap');el.removeAttribute('data-nk-w');el.removeAttribute('data-nk-row');el.removeAttribute('data-nk-scroll');el.removeAttribute('data-nk-card')})}catch(e){}}
window.NK=NK;
var st=document.getElementById('nk-style')||document.createElement('style');st.id='nk-style';
st.textContent='[data-nk-p]{display:none!important}[data-nk-host]{display:block;width:100%;min-width:0;max-width:100%;flex:1 1 100%;align-self:stretch;box-sizing:border-box}'+
'[data-nk-bare]{background:transparent!important;border-color:transparent!important;box-shadow:none!important;outline:none!important;backdrop-filter:none!important;-webkit-backdrop-filter:none!important;padding:0!important}'+
'[data-nk-bare]::before,[data-nk-bare]::after{display:none!important}'+
'@media (max-width:900px){'+
'[data-nk-scroll]{overflow-x:hidden!important;max-width:100vw!important;box-sizing:border-box!important}'+
'[data-nk-w]{width:100%!important;min-width:0!important;max-width:100%!important;box-sizing:border-box!important}'+
'[data-nk-row]{flex-direction:column!important;align-items:stretch!important}'+
'[data-nk-card]{width:100%!important;min-width:0!important;max-width:calc(100vw - 24px)!important;box-sizing:border-box!important;overflow-x:hidden!important}'+
'}';
(document.head||document.documentElement).appendChild(st);
function val(t){if(!t)return null;if(t.type==='checkbox'||t.type==='radio')return !!t.checked;if('value' in t&&t.tagName!=='BUTTON'&&t.tagName!=='LI')return t.value;var d=t.getAttribute('data-nk-value');return d==null?null:d}
NK.call=async function(k,n,v){
 var payload=JSON.stringify(v===undefined?null:v);
 for(var i=0;i<25;i++){
  var api=window.pywebview&&window.pywebview.api;
  if(api&&typeof api.customCallback==='function'){
   try{
    var r=await api.customCallback('_nk_cb',String(k),String(n),payload);
    if(typeof r==='string'){try{return JSON.parse(r)}catch(e){}}
    return r==null?null:r;
   }catch(e){console.error('NightyKit call failed',e);return null}
  }
  await new Promise(function(res){setTimeout(res,80)});
 }
 return null;
};
function unit(k,root,host){
 var u={key:k,root:root,host:host,on:[],clean:[]};
 u.api={key:k,root:root,host:host,call:function(n,v){return NK.call(k,n,v)},on:function(f){u.on.push(f)},cleanup:function(f){u.clean.push(f)},close:function(){NK.close(k)},
  $:function(s){return root.querySelector(s)},$$:function(s){return Array.prototype.slice.call(root.querySelectorAll(s))}};
 return u;
}
function wire(u){
 var r=u.root;
 r.addEventListener('click',function(e){var t=e.target&&e.target.closest?e.target.closest('[data-nk-click]'):null;if(t&&r.contains(t))NK.call(u.key,t.getAttribute('data-nk-click'),val(t))});
 r.addEventListener('change',function(e){var t=e.target,n=t&&t.getAttribute&&t.getAttribute('data-nk-change');if(n)NK.call(u.key,n,val(t))});
 r.addEventListener('input',function(e){var t=e.target,n=t&&t.getAttribute&&t.getAttribute('data-nk-input');if(n)NK.call(u.key,n,val(t))});
}
function clean(u){if(!u)return;var c=u.clean.splice(0);for(var i=0;i<c.length;i++)try{c[i]()}catch(e){console.error(e)}u.on.length=0}
function run(u,js){if(!js)return;try{new Function('nk',js)(u.api)}catch(e){console.error('NightyKit script error ('+u.key+')',e)}}
function scroller(h){for(var e=h.parentElement;e&&e!==document.body;e=e.parentElement){var mh=getComputedStyle(e).maxHeight;if(mh&&mh!=='none'&&parseFloat(mh)>0)return e}return null}
function fit(h){
 var s=NK.specs[h.__nk]||{},el=s.mode==='frame'?h.__nkFrame:h;if(!el)return;
 if(s.height){el.style.height=typeof s.height==='number'?s.height+'px':s.height;return}
 if(!s.fill||!h.isConnected)return;
 var v=scroller(h),m=h.closest('main'),b;
 if(v)b=v.getBoundingClientRect().top+parseFloat(getComputedStyle(v).maxHeight)-(parseFloat(getComputedStyle(v).paddingBottom)||0);
 else b=m?m.getBoundingClientRect().bottom-(parseFloat(getComputedStyle(m).paddingBottom)||0):innerHeight;
 b=Math.min(innerHeight,b);
 el.style.height=Math.max(s.min||240,Math.floor(b-h.getBoundingClientRect().top-(s.gap==null?16:s.gap)))+'px';
}
NK.fit=function(){NK.hosts.forEach(function(h){fit(h)})};
var PRE='<script>(function(){var P=parent,H=[],nk=window.nk={busy:null,onpending:null,'+
 'call:function(n,v){try{return P.NK.callFrom(window,n,v)}catch(e){return Promise.resolve(null)}},'+
 'on:function(f){H.push(f)},swap:function(){try{P.NK.swapFrom(window)}catch(e){}}};'+
 'addEventListener("message",function(e){if(e.source!==P)return;var d=e.data;if(d&&d.__nk==="pending"){nk.onpending&&nk.onpending();return}'+
 'for(var i=0;i<H.length;i++)try{H[i](d)}catch(x){console.error(x)}})})()<\/script>';
function pre(html){
 html=String(html||'');
 var m=/<head[^>]*>/i.exec(html);if(m)return html.slice(0,m.index+m[0].length)+PRE+html.slice(m.index+m[0].length);
 m=/<!doctype[^>]*>/i.exec(html);if(m)return html.slice(0,m.index+m[0].length)+PRE+html.slice(m.index+m[0].length);
 return PRE+html;
}
function frameOf(w){var f=null;NK.hosts.forEach(function(h){if(h.__nkFrame&&h.__nkFrame.contentWindow===w)f=h});return f}
NK.callFrom=function(w,n,v){var h=frameOf(w);return h?NK.call(h.__nk,n,v):Promise.resolve(null)};
NK.swapFrom=function(w){var h=frameOf(w);if(h&&h.__nkPending){var s=h.__nkPending;h.__nkPending=null;h.__nkSig=JSON.stringify(s);h.__nkFrame.srcdoc=pre(s.html)}};
function busy(f){try{var w=f.contentWindow;return !!(w&&w.nk&&typeof w.nk.busy==='function'&&w.nk.busy())}catch(e){return false}}
function render(h,s,soft,force){
 var sig=JSON.stringify(s);if(h.__nkSig===sig&&!force)return;h.__nkSig=sig;
 if(s.mode==='frame'){
  var f=h.__nkFrame;
  if(!f){
   f=document.createElement('iframe');f.title=s.title||'';if(s.cls)f.className=s.cls;f.setAttribute('allow','clipboard-write; autoplay');
   f.style.cssText='display:block;width:100%;height:100%;border:0;outline:0;background:transparent;color-scheme:light;overflow:hidden'+(s.style?';'+s.style:'');
   h.__nkFrame=f;f.addEventListener('load',function(){fit(h)});h.appendChild(f);
  }else if(soft&&busy(f)){h.__nkSig=null;h.__nkPending=s;try{f.contentWindow.postMessage({__nk:'pending'},'*')}catch(e){}return}
  h.__nkPending=null;f.srcdoc=pre(s.html);fit(h);return;
 }
 clean(h.__nkU);
 var root=s.mode==='plain'?h:(h.shadowRoot||h.attachShadow({mode:'open'}));
 if(!h.__nkU||h.__nkU.root!==root){h.__nkU=unit(h.__nk,root,h);wire(h.__nkU)}
 root.innerHTML=(s.mode==='plain'?'':'<style>:host{display:block;width:100%}</style>')+(s.css?'<style>'+s.css+'</style>':'')+(s.html||'');
 run(h.__nkU,s.js);fit(h);
}
function keyOf(p){var t=p&&p.textContent;return t&&t.charCodeAt(0)===0x2063&&t.lastIndexOf(MARK,0)===0?t.slice(MARK.length).trim():null}
function drop(p){
 var h=NK.hosts.get(p);if(!h)return;NK.hosts.delete(p);clean(h.__nkU);h.remove();
 if(p.isConnected)p.removeAttribute('data-nk-p');
 var c=h.__nkCard;if(c){var still=false;NK.hosts.forEach(function(x){if(x.__nkCard===c)still=true});if(!still)c.removeAttribute('data-nk-bare')}
 var dc=h.__nkDomCard;if(dc){var cUsed=false;NK.hosts.forEach(function(x){if(x.__nkDomCard===dc)cUsed=true});if(!cUsed)dc.removeAttribute('data-nk-card')}
 var ws=h.__nkWs;if(ws){for(var i=0;i<ws.length;i++){var el=ws[i],used=false;NK.hosts.forEach(function(x){if(x.__nkWs&&x.__nkWs.indexOf(el)!==-1)used=true});if(!used){el.removeAttribute('data-nk-w');el.removeAttribute('data-nk-row')}}}
 var sc=h.__nkSc;if(sc){var sUsed=false;NK.hosts.forEach(function(x){if(x.__nkSc===sc)sUsed=true});if(!sUsed)sc.removeAttribute('data-nk-scroll')}
}
function syncTheme(c){try{var el=c||document.querySelector('.card');if(!el)return;var cs=getComputedStyle(el);var bg=cs.backgroundColor;var r=document.documentElement.style;if(bg&&bg!=='rgba(0, 0, 0, 0)'&&bg!=='transparent')r.setProperty('--nk-card-bg',bg);if(cs.borderColor&&cs.borderColor!=='rgba(0, 0, 0, 0)')r.setProperty('--nk-card-border',cs.borderColor);if(cs.color)r.setProperty('--nk-text',cs.color)}catch(e){}}
function mount(p,k){
 var s=NK.specs[k];if(!s||!p.parentNode)return;
 p.setAttribute('data-nk-p','');
 var h=document.createElement('div');h.setAttribute('data-nk-host',k);h.__nk=k;
 p.parentNode.insertBefore(h,p.nextSibling);NK.hosts.set(p,h);
 var c=p.closest('.card');syncTheme(c);if(s.bare&&c){c.setAttribute('data-nk-bare','');h.__nkCard=c}
 if(c){
  c.setAttribute('data-nk-card','1');h.__nkDomCard=c;
  var cur=c.parentElement,ws=[];
  for(var d=0;d<5&&cur&&cur!==document.body;d++,cur=cur.parentElement){
   var cs=getComputedStyle(cur);
   if(cs.overflowY==='auto'||cs.overflowY==='scroll'||cur.tagName==='MAIN'){cur.setAttribute('data-nk-scroll','1');h.__nkSc=cur;break}
   cur.setAttribute('data-nk-w','1');
   if(cs.display==='flex'&&cs.flexDirection==='row')cur.setAttribute('data-nk-row','1');
   ws.push(cur);
  }
  h.__nkWs=ws;
 }
 render(h,s,false);
 [60,250,700,1500].forEach(function(t){setTimeout(function(){fit(h)},t)});
}
function check(p){
 var k=keyOf(p),h=NK.hosts.get(p);
 if(k===null){if(h)drop(p);return}
 if(h&&h.__nk===k&&h.parentNode===p.parentNode)return;
 if(h)drop(p);
 mount(p,k);
}
function scan(n){if(!n||n.nodeType!==1)return;if(n.tagName==='P'){check(n);return}if(!n.firstElementChild)return;var ps=n.getElementsByTagName('p');for(var i=0;i<ps.length;i++)check(ps[i])}
NK.scan=function(){if(document.body)scan(document.body)};
NK.put=function(k,s,soft){
 NK.specs[k]=s;var hit=false;
 NK.hosts.forEach(function(h){if(h.__nk===k){hit=true;render(h,s,!!soft)}});
 if(!hit)NK.scan();
};
NK.load=function(all){for(var k in all)NK.specs[k]=all[k];NK.hosts.forEach(function(h){var s=NK.specs[h.__nk];if(s)render(h,s,true)});NK.scan()};
NK.send=function(k,d){
 NK.hosts.forEach(function(h){if(h.__nk!==k)return;if(h.__nkFrame){try{h.__nkFrame.contentWindow.postMessage(d,'*')}catch(e){}}else if(h.__nkU)h.__nkU.on.forEach(function(f){try{f(d)}catch(e){console.error(e)}})});
 var o=NK.pops[k];if(o&&o.__nkU)o.__nkU.on.forEach(function(f){try{f(d)}catch(e){console.error(e)}});
};
NK.broadcast=function(ks,d){if(d&&d.type==='state'&&d.data)NK.lastState=d.data;for(var i=0;i<ks.length;i++)NK.send(ks[i],d)};
NK.ensureState=function(k,cb){if(NK.lastState)try{cb(NK.lastState)}catch(e){}var now=Date.now();if(!NK._reqAt||now-NK._reqAt>350){NK._reqAt=now;NK.call(k,'get_state').then(function(s){if(s){NK.lastState=s;NK.broadcast(Object.keys(NK.specs),{type:'state',data:s})}})}};
NK.popup=function(k,s){
 NK.close(k,true);
 var o=document.createElement('div');o.setAttribute('data-nk-pop',k);
 o.style.cssText='position:fixed;inset:0;z-index:2147483000;display:grid;place-items:center;padding:16px;box-sizing:border-box;background:'+(s.dim===false?'transparent':'rgba(0,0,0,.65)')+';backdrop-filter:blur(5px);opacity:0;transition:opacity .16s ease';
 var box=document.createElement('div');box.style.cssText='max-width:100%;max-height:100%;display:grid;place-items:center';o.appendChild(box);
 var root=box.attachShadow({mode:'open'});
 root.innerHTML='<style>:host{display:block;max-width:100%;transform:translateY(6px) scale(.98);transition:transform .2s cubic-bezier(.2,.8,.2,1)}:host(.on){transform:none}</style>'+(s.css?'<style>'+s.css+'</style>':'')+(s.html||'');
 document.body.appendChild(o);o.__nkU=unit(k,root,box);o.__nkOut=s.outside!==false;wire(o.__nkU);NK.pops[k]=o;
 run(o.__nkU,s.js);
 requestAnimationFrame(function(){o.style.opacity='1';box.classList.add('on')});
 var down=false;
 o.addEventListener('mousedown',function(e){down=e.target===o||e.target===box});
 o.addEventListener('mouseup',function(e){if(down&&(e.target===o||e.target===box)&&o.__nkOut)NK.close(k);down=false});
};
NK.close=function(k,now){
 var o=NK.pops[k];if(!o)return;delete NK.pops[k];clean(o.__nkU);
 if(now){o.remove();return}
 o.style.opacity='0';o.style.pointerEvents='none';setTimeout(function(){o.remove()},170);
};
addEventListener('keydown',function(e){if(e.key!=='Escape')return;var ks=Object.keys(NK.pops);for(var i=ks.length-1;i>=0;i--){if(NK.pops[ks[i]].__nkOut){NK.close(ks[i]);break}}});
addEventListener('resize',function(){NK.fit()});
NK.obs=new MutationObserver(function(ms){
 var gone=false;
 for(var i=0;i<ms.length;i++){
  var m=ms[i];
  if(m.type==='characterData'){var p=m.target.parentNode;if(p&&p.tagName==='P')check(p);continue}
  if(m.target&&m.target.tagName==='P')check(m.target);
  var a=m.addedNodes;for(var j=0;j<a.length;j++)scan(a[j]);
  if(m.removedNodes.length)gone=true;
 }
 if(gone)NK.hosts.forEach(function(h,p){if(!p.isConnected||!h.isConnected)drop(p)});
});
var rootTarget=document.body||document.documentElement;
if(rootTarget)NK.obs.observe(rootTarget,{childList:true,subtree:true,characterData:true});
NK.scan();
})();'''

    NK_SENT = [False]

    def nk_esc(v):
        return nk_html.escape("" if v is None else str(v), quote=True)

    def nk_js(code):
        try:
            evaluate_js(code)
            return True
        except Exception:
            return False

    def nk_log(msg):
        try:
            clean_msg = sanitize_log_text(msg)
        except NameError:
            clean_msg = str(msg)
        try:
            print(clean_msg, type_="ERROR")
        except TypeError:
            print(clean_msg)

    def nk_route(key, name, value=None):
        fn = (UI._nk["on"].get(str(key)) or {}).get(str(name))
        if fn is None:
            return None
        try:
            v = nk_json.loads(value) if isinstance(value, str) else value
        except Exception:
            v = value
        try:
            try:
                ps = list(nk_inspect.signature(fn).parameters.values())
                takes = any(p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD, p.VAR_POSITIONAL) for p in ps)
            except (TypeError, ValueError):
                takes = True
            out = fn(v) if takes else fn()
            if nk_inspect.isawaitable(out):
                try:
                    safe_create_task(out)
                except NameError:
                    loop = getattr(bot, "loop", None)
                    if loop is not None:
                        nk_asyncio.run_coroutine_threadsafe(out, loop)
                return None
            return None if out is None else nk_json.dumps(out)
        except Exception as e:
            nk_log(f"NightyKit: {key}.{name} failed: {e}")
            return None

    nk_route.__name__ = "_nk_cb"
    nk_route.__qualname__ = "_nk_cb"

    def nk_boot():
        try:
            callback_store.register(nk_route)
        except Exception:
            pass
        NK_SENT[0] = nk_js(NK_JS + ";window.NK&&NK.load(%s)" % nk_json.dumps(UI._nk["views"]))

    def nk_push(key, soft=False):
        if not NK_SENT[0]:
            nk_boot()
            return
        nk_js("window.NK&&NK.put(%s,%s,%s)" % (nk_json.dumps(key), nk_json.dumps(UI._nk["views"][key]), "true" if soft else "false"))

    def nk_view(parent, key, html="", css="", js="", mode="shadow", on=None, bare=False, fill=False, height=None, **extra):
        key = str(key)
        spec = {"mode": mode, "html": html, "css": css, "js": js, "bare": bool(bare), "fill": bool(fill), "height": height}
        spec.update(extra)
        UI._nk["views"][key] = spec
        UI._nk["on"][key] = dict(on or {})
        el = parent.create_ui_element(UI.Text, content="⁣nk:" + key)
        nk_push(key)
        return el

    def nk_set(key, soft=False, on=None, **changes):
        key = str(key)
        if key not in UI._nk["views"]:
            return
        UI._nk["views"][key].update(changes)
        if on is not None:
            UI._nk["on"][key] = dict(on)
        nk_push(key, soft)

    def nk_send(key, data):
        nk_js("window.NK&&NK.send(%s,%s)" % (nk_json.dumps(str(key)), nk_json.dumps(data)))

    def nk_broadcast(keys, data):
        nk_js("window.NK&&NK.broadcast(%s,%s)" % (nk_json.dumps([str(k) for k in keys]), nk_json.dumps(data)))

    def nk_popup(key, html, css="", js="", on=None, outside=True, dim=True):
        key = str(key)
        UI._nk["on"][key] = dict(on or {})
        if not NK_SENT[0]:
            nk_boot()
        nk_js("window.NK&&NK.popup(%s,%s)" % (nk_json.dumps(key), nk_json.dumps({"html": html, "css": css, "js": js, "outside": bool(outside), "dim": bool(dim)})))

    def nk_close(key):
        key_s = str(key)
        UI._nk["on"].pop(key_s, None)
        nk_js("window.NK&&NK.close(%s)" % nk_json.dumps(key_s))

    def nk_listen():
        if not getattr(socketio, "_is_multi_listener_patched", False):
            plain_on = socketio.on
            socketio._event_registry = {}
            socketio._is_multi_listener_patched = True

            def nk_patched_on(message, namespace=None):
                def deco(func):
                    k = (message, namespace)
                    if k not in socketio._event_registry:
                        socketio._event_registry[k] = []

                        def nk_dispatch(*args, **kwargs):
                            for h in list(socketio._event_registry[k]):
                                try:
                                    ps = nk_inspect.signature(h).parameters.values()
                                    va = any(p.kind == p.VAR_POSITIONAL for p in ps)
                                    vk = any(p.kind == p.VAR_KEYWORD for p in ps)
                                    n = sum(1 for p in ps if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD))
                                    names = {p.name for p in ps}
                                    h(*(args if va else args[:n]), **(kwargs if vk else {a: b for a, b in kwargs.items() if a in names}))
                                except Exception as e:
                                    try:
                                        err_s = sanitize_log_text(e)
                                    except Exception:
                                        err_s = type(e).__name__
                                    print(f"SIO Registry: Error running listener for '{message}': {err_s}", type_="ERROR")
                        if namespace:
                            plain_on(message, namespace=namespace)(nk_dispatch)
                        else:
                            plain_on(message)(nk_dispatch)
                    if getattr(func, "_is_cui_con", False):
                        socketio._event_registry[k] = [h for h in socketio._event_registry[k] if not getattr(h, "_is_cui_con", False)]
                    if func not in socketio._event_registry[k]:
                        socketio._event_registry[k].append(func)
                    return func
                return deco
            socketio.on = nk_patched_on

        def nk_con(*_):
            try:
                sid = request.sid
            except Exception:
                sid = None
            if sid is None or sid != UI._nk["sid"][0]:
                UI._nk["sid"][0] = sid
                nk_boot()
        nk_con._nk_con = True
        reg = getattr(socketio, "_event_registry", None)
        if isinstance(reg, dict):
            for k in list(reg):
                if k[0] == "connect":
                    reg[k] = [h for h in reg[k] if not getattr(h, "_nk_con", False) and not getattr(h, "_vc_manager_socket_handler", False)]
        socketio.on("connect")(nk_con)

    try:
        nk_listen()
    except Exception as e:
        nk_log(f"NightyKit: reconnect hook failed: {e}")
    nk_boot()

    # ==================== DATA PERSISTENCE ====================

    VC_DATA_PATH = Path(getScriptsPath()) / "json" / "vc_manager_data.json"
    TOKENS_DATA_PATH = Path(getScriptsPath()) / "json" / "vc_manager_tokens.json"

    VC_DATA_PATH.parent.mkdir(parents=True, exist_ok=True)
    TOKENS_DATA_PATH.parent.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        for private_path in [TOKENS_DATA_PATH, *TOKENS_DATA_PATH.parent.glob(f"{TOKENS_DATA_PATH.name}.corrupt-*.backup")]:
            if private_path.exists():
                try:
                    os.chmod(private_path, 0o600)
                except OSError as error:
                    print(f"[VC Manager] Could not restrict access to {private_path.name}: {error}", type_="ERROR")

    file_lock = getattr(bot, "_vc_manager_file_lock", None)
    if file_lock is None:
        file_lock = threading.RLock()
        bot._vc_manager_file_lock = file_lock

    _data_cache = None
    _tokens_cache = None

    def fresh_data():
        return {
            "version": 4,
            "total_vc_time_seconds": 0.0,
            "sessions": [],
            "participant_history": {},
            "reconnect_channel": None,
            "presets": {},
            "watchlist": [],
            "settings": {
                "auto_disconnect_minutes": None,
                "leave_when_alone": False,
                "muted": False,
                "deafened": False,
                "streaming": False,
                "camera_on": False,
                "auto_reconnect": False,
                "alt_auto_reconnect": True,
                "mirror_controls_to_alts": True,
                "lock_channel": False,
                "activity_alerts": False,
                "auto_follow": False,
                "follow_target_id": "",
                "slash_responses": {
                    "ephemeral": True,
                    "use_theme": True,
                    "detailed_status": True
                }
            }
        }

    _TOKEN_LOG_RE = re.compile(
        r"(?:mfa\.[A-Za-z0-9_-]{20,}|[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{20,})"
    )

    def sanitize_log_text(value):
        """Redact known and pattern-matched Discord tokens before printing."""
        text = str(value or "")
        if not text:
            return text
        secrets = []
        try:
            primary = get_primary_account_token()
            if primary and len(primary) >= 16:
                secrets.append(primary)
        except Exception:
            pass
        try:
            for client in list(token_clients.values()):
                tok = getattr(client, "token", "")
                if tok and len(tok) >= 16:
                    secrets.append(tok)
        except Exception:
            pass
        for secret in secrets:
            if secret in text:
                text = text.replace(secret, "[REDACTED_TOKEN]")
        return _TOKEN_LOG_RE.sub("[REDACTED_TOKEN]", text)

    def clean_token_input(raw_value):
        """Strip quotes, backticks, header labels, whitespace, and invisible characters."""
        text = str(raw_value or "")
        text = re.sub(r"[\u200b-\u200f\u202a-\u202e\ufeff]", "", text)
        text = text.strip()
        if text.lower().startswith("authorization:"):
            text = text.split(":", 1)[1].strip()
        text = text.strip("`\"' \t\r\n")
        return text

    def is_valid_snowflake(value):
        s = str(value or "").strip()
        return s.isascii() and s.isdigit() and 15 <= len(s) <= 22

    def backup_broken_file(path):
        """Preserve an unreadable JSON file once per script generation."""
        path_key = str(path)
        if path_key in runtime_state["backed_up_files"] or not path.exists():
            return None
        runtime_state["backed_up_files"].add(path_key)
        try:
            timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
            backup_path = path.with_name(f"{path.name}.corrupt-{timestamp}.backup")
            if path == TOKENS_DATA_PATH and os.name == "posix":
                with open(path, "rb") as source:
                    fd = os.open(backup_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                    with os.fdopen(fd, "wb") as target:
                        shutil.copyfileobj(source, target)
            else:
                shutil.copy2(path, backup_path)
            return backup_path
        except Exception as backup_error:
            print(f"[VC Manager] Could not back up broken file {path.name}: {backup_error}", type_="ERROR")
            return None

    def load_data(force=False, readonly=False):
        nonlocal _data_cache
        with file_lock:
            if not force and isinstance(_data_cache, dict):
                return _data_cache if readonly else copy.deepcopy(_data_cache)
            try:
                if VC_DATA_PATH.exists():
                    with open(VC_DATA_PATH, 'r', encoding='utf-8') as f:
                        data = json.load(f)
                        if not isinstance(data, dict):
                            raise ValueError("VC data root must be an object")
                        base = fresh_data()
                        total_seconds = float(data.get("total_vc_time_seconds", 0.0))
                        base["total_vc_time_seconds"] = total_seconds if math.isfinite(total_seconds) and total_seconds >= 0 else 0.0
                        sessions = data.get("sessions", [])
                        base["sessions"] = [item for item in sessions if isinstance(item, dict)] if isinstance(sessions, list) else []
                        participant_history = data.get("participant_history", {})
                        if isinstance(participant_history, dict):
                            base["participant_history"] = {
                                str(user_id): entry
                                for user_id, entry in participant_history.items()
                                if isinstance(entry, dict)
                            }
                        presets = data.get("presets", {})
                        if isinstance(presets, dict):
                            clean_presets = {}
                            for name, entry in presets.items():
                                pname = str(name).strip()[:64]
                                if (
                                    pname
                                    and isinstance(entry, dict)
                                    and str(entry.get("guild_id") or "").isdigit()
                                    and str(entry.get("channel_id") or "").isdigit()
                                ):
                                    clean_presets[pname] = dict(entry)
                                    if len(clean_presets) >= 100:
                                        break
                            base["presets"] = clean_presets
                        watchlist = data.get("watchlist", [])
                        if isinstance(watchlist, list):
                            base["watchlist"] = sorted({
                                str(uid).strip() for uid in watchlist
                                if str(uid).strip().isdigit() and 17 <= len(str(uid).strip()) <= 20
                            })[:100]
                        saved_channel = data.get("reconnect_channel")
                        if isinstance(saved_channel, dict) and str(saved_channel.get("guild_id", "")).isdigit() and str(saved_channel.get("channel_id", "")).isdigit():
                            base["reconnect_channel"] = {
                                "guild_id": str(saved_channel["guild_id"]),
                                "channel_id": str(saved_channel["channel_id"]),
                                "channel_name": str(saved_channel.get("channel_name") or "Voice Channel"),
                            }
                        if isinstance(data.get("settings"), dict):
                            stored_settings = dict(data["settings"])
                            stored_slash = stored_settings.pop("slash_responses", None)
                            base["settings"].update(stored_settings)
                            if isinstance(stored_slash, dict):
                                base["settings"]["slash_responses"].update(stored_slash)
                        _data_cache = base
                        return copy.deepcopy(base)
                base = fresh_data()
                _data_cache = base
                return copy.deepcopy(base)
            except Exception as e:
                print(f"[VC Manager] Error loading data: {sanitize_log_text(e)}", type_="ERROR")
                backup_broken_file(VC_DATA_PATH)
                return fresh_data()

    def open_json_for_write(path, exclusive=False):
        if os.name != "posix":
            return open(path, "x" if exclusive else "w", encoding="utf-8", newline="\n")
        flags = os.O_WRONLY | os.O_CREAT
        flags |= os.O_EXCL if exclusive else os.O_TRUNC
        fd = os.open(path, flags, 0o600)
        try:
            os.chmod(path, 0o600)
            return os.fdopen(fd, "w", encoding="utf-8", newline="\n")
        except Exception:
            os.close(fd)
            raise

    def write_json_file(path, data, label):
        """Write JSON safely, including Windows hosts that briefly lock targets."""
        tmp = None
        try:
            with file_lock:
                tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
                with open_json_for_write(tmp, exclusive=True) as file:
                    json.dump(data, file, indent=4, ensure_ascii=False)
                    file.flush()
                    os.fsync(file.fileno())

                last_error = None
                for attempt in range(5):
                    try:
                        os.replace(tmp, path)
                        return True
                    except PermissionError as error:
                        last_error = error
                        if path.exists():
                            try:
                                os.chmod(path, 0o600)
                            except OSError:
                                pass
                        time.sleep(0.08 * (attempt + 1))

            # Antivirus software or sync tools may block file replacement while
            # allowing writes. Keep the fallback under the process lock.
                try:
                    with open_json_for_write(path) as file:
                        json.dump(data, file, indent=4, ensure_ascii=False)
                        file.flush()
                        os.fsync(file.fileno())
                    return True
                except Exception as overwrite_error:
                    raise OSError(
                        f"atomic replace failed ({last_error}); direct overwrite failed ({overwrite_error})"
                    ) from overwrite_error
        except Exception as error:
            print(
                f"[VC Manager] Error saving {label}: {sanitize_log_text(error)}. "
                "Close any editor or sync tool using the JSON file, then try again.",
                type_="ERROR"
            )
            return False
        finally:
            if tmp and tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    def save_data(data):
        nonlocal _data_cache
        with file_lock:
            ok = write_json_file(VC_DATA_PATH, data, "VC data")
            if ok:
                _data_cache = copy.deepcopy(data)
            return ok

    def update_data(mutator):
        """Atomically load, mutate, and persist VC data under file_lock."""
        with file_lock:
            data = load_data()
            result = mutator(data)
            if result is False:
                return False
            return save_data(data)

    def _dpapi_protect(secret):
        raw = str(secret or "")
        if not raw or os.name != "nt" or raw.startswith("dpapi:"):
            return raw
        try:
            import ctypes
            import ctypes.wintypes as wintypes

            class DATA_BLOB(ctypes.Structure):
                _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]

            crypt32 = ctypes.windll.crypt32
            kernel32 = ctypes.windll.kernel32
            crypt32.CryptProtectData.argtypes = [
                ctypes.POINTER(DATA_BLOB), wintypes.LPCWSTR, ctypes.POINTER(DATA_BLOB),
                ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(DATA_BLOB),
            ]
            crypt32.CryptProtectData.restype = wintypes.BOOL
            kernel32.LocalFree.argtypes = [ctypes.c_void_p]

            plain = raw.encode("utf-8")
            buf = ctypes.create_string_buffer(plain, len(plain))
            in_blob = DATA_BLOB(len(plain), buf)
            out_blob = DATA_BLOB()
            # CRYPTPROTECT_UI_FORBIDDEN = 0x1
            if not crypt32.CryptProtectData(ctypes.byref(in_blob), "NightyVCManager", None, None, None, 0x1, ctypes.byref(out_blob)):
                print("[VC Manager] Windows DPAPI encryption failed; token saved unencrypted.", type_="ERROR")
                return raw
            try:
                cipher = ctypes.string_at(out_blob.pbData, out_blob.cbData)
                return "dpapi:" + base64.b64encode(cipher).decode("ascii")
            finally:
                kernel32.LocalFree(out_blob.pbData)
        except Exception as dpapi_err:
            print(f"[VC Manager] Windows DPAPI encryption error ({type(dpapi_err).__name__}); token saved unencrypted.", type_="ERROR")
            return raw

    def _dpapi_unprotect(stored):
        raw = str(stored or "")
        if not raw.startswith("dpapi:") or os.name != "nt":
            return raw
        try:
            import ctypes
            import ctypes.wintypes as wintypes

            class DATA_BLOB(ctypes.Structure):
                _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]

            crypt32 = ctypes.windll.crypt32
            kernel32 = ctypes.windll.kernel32
            crypt32.CryptUnprotectData.argtypes = [
                ctypes.POINTER(DATA_BLOB), ctypes.POINTER(wintypes.LPWSTR), ctypes.POINTER(DATA_BLOB),
                ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(DATA_BLOB),
            ]
            crypt32.CryptUnprotectData.restype = wintypes.BOOL
            kernel32.LocalFree.argtypes = [ctypes.c_void_p]

            cipher = base64.b64decode(raw[6:].encode("ascii"))
            buf = ctypes.create_string_buffer(cipher, len(cipher))
            in_blob = DATA_BLOB(len(cipher), buf)
            out_blob = DATA_BLOB()
            if not crypt32.CryptUnprotectData(ctypes.byref(in_blob), None, None, None, None, 0x1, ctypes.byref(out_blob)):
                return ""
            try:
                return ctypes.string_at(out_blob.pbData, out_blob.cbData).decode("utf-8")
            finally:
                kernel32.LocalFree(out_blob.pbData)
        except Exception:
            return ""

    def load_tokens(force=False, readonly=False):
        nonlocal _tokens_cache
        with file_lock:
            if not force and isinstance(_tokens_cache, dict) and not _tokens_cache.get("_load_error"):
                return _tokens_cache if readonly else copy.deepcopy(_tokens_cache)
            try:
                if TOKENS_DATA_PATH.exists():
                    with open(TOKENS_DATA_PATH, 'r', encoding='utf-8') as f:
                        data = json.load(f)
                        if not isinstance(data, dict) or not isinstance(data.get("tokens", []), list):
                            raise ValueError("Token data must contain a tokens list")
                        for item in data.get("tokens", []):
                            if isinstance(item, dict) and isinstance(item.get("token"), str) and item["token"].startswith("dpapi:"):
                                raw_blob = item["token"]
                                plain = _dpapi_unprotect(raw_blob)
                                if plain:
                                    item["token"] = plain
                                else:
                                    item["_dpapi_raw"] = raw_blob
                                    item["token"] = ""
                                    print(f"[VC Manager] Could not decrypt DPAPI token for {item.get('name', 'account')}; preserved encrypted blob on disk.", type_="ERROR")
                        _tokens_cache = data
                        return copy.deepcopy(data)
                data = {"tokens": []}
                _tokens_cache = data
                return copy.deepcopy(data)
            except Exception as e:
                print(f"[VC Manager] Error loading tokens: {sanitize_log_text(e)}", type_="ERROR")
                backup_path = backup_broken_file(TOKENS_DATA_PATH)
                backup_note = f" A backup was saved as {backup_path.name}." if backup_path else ""
                return {
                    "tokens": [],
                    "_load_error": (
                        f"VC Manager could not read {TOKENS_DATA_PATH.name}. The file may contain broken JSON or Nighty may not have file access. "
                        f"Fix or rename the file, then reload the script. VC Manager left the file untouched.{backup_note}"
                    )
                }

    def save_tokens(data):
        nonlocal _tokens_cache
        with file_lock:
            disk_data = copy.deepcopy(data)
            if os.name == "nt":
                for item in disk_data.get("tokens", []):
                    if not isinstance(item, dict):
                        continue
                    preserved = item.pop("_dpapi_raw", None)
                    if isinstance(item.get("token"), str) and item["token"]:
                        item["token"] = _dpapi_protect(item["token"])
                    elif isinstance(preserved, str) and preserved.startswith("dpapi:"):
                        item["token"] = preserved
            ok = write_json_file(TOKENS_DATA_PATH, disk_data, "tokens")
            if ok:
                _tokens_cache = copy.deepcopy(data)
            return ok

    def update_saved_token(token_id, **changes):
        """Update one saved account without exposing its token in logs."""
        token_id = str(token_id or "")
        if not token_id:
            return False
        with file_lock:
            data = load_tokens()
            if data.get("_load_error"):
                return False
            for item in data.get("tokens", []):
                if isinstance(item, dict) and str(item.get("id") or "") == token_id:
                    item.update(changes)
                    return save_tokens(data)
        return False

    def record_token_session(token_id, session):
        """Append one managed-account voice session without exposing its token."""
        token_id = str(token_id or "")
        if not token_id or not isinstance(session, dict):
            return False
        with file_lock:
            data = load_tokens()
            if data.get("_load_error"):
                return False
            for item in data.get("tokens", []):
                if not isinstance(item, dict) or str(item.get("id") or "") != token_id:
                    continue
                sessions = item.get("sessions", [])
                if not isinstance(sessions, list):
                    sessions = []
                sessions.append(dict(session))
                item["sessions"] = [entry for entry in sessions if isinstance(entry, dict)][-100:]
                try:
                    duration = max(0.0, float(session.get("duration_seconds", 0) or 0))
                except (TypeError, ValueError):
                    duration = 0.0
                try:
                    previous_total = max(0.0, float(item.get("total_vc_time_seconds", 0) or 0))
                except (TypeError, ValueError):
                    previous_total = 0.0
                item["total_vc_time_seconds"] = previous_total + duration
                return save_tokens(data)
        return False

    # ==================== SCRIPT STATE ====================

    active_channel = None
    reconnect_target = dict(previous_managed_target) if previous_managed_target else None
    connection_start_time = previous_connection_start_time
    disconnect_task = None
    intentional_disconnect = False
    is_muted = False
    is_deafened = False
    is_streaming = False
    is_camera_on = False
    is_auto_reconnect = False
    is_alt_auto_reconnect = True
    is_mirror_controls = True
    is_lock_channel = False
    is_activity_alerts = False
    is_auto_follow = False
    follow_target_id = ""
    is_auto_view_stream = False
    auto_view_target_id = ""
    pacing_join_min = 1.0
    pacing_join_max = 2.0
    pacing_anti_move = 3.0
    pacing_reconnect_base = 3.0
    soundboard_cache = []
    soundboard_guild_id = ""
    is_leave_when_alone = False
    _primary_stream_pending_until = 0.0
    _last_anti_move_at = 0.0
    watchlist_ids = set()
    last_watchlist_sighting = None
    sniper_target = None
    bulk_import_requests = {}
    selected_server_id = None
    selected_channel_id = None
    selected_token_id = None
    selected_token_guild_id = None
    selected_token_channel_id = None
    _updating_dropdowns = False
    ui_refs = {}
    participant_profile_requests = set()
    token_add_requests = {}
    status_editor_channel_id = None
    # VC Manager owns connections opened through this script. Ignore Nighty's
    # separate voice session.
    managed_target = previous_managed_target

    # Multi-token state
    token_clients = {}
    runtime_state["token_clients"] = token_clients
    participant_sessions = runtime_state["participant_sessions"]

    def selected_item_id(value):
        if isinstance(value, (list, tuple)):
            value = value[0] if value else None
        if isinstance(value, dict):
            value = value.get("id") or value.get("title")
        return str(value).strip() if value is not None else ""

    def safe_discord_asset_url(url, allow_svg_data=False):
        value = str(url or "").strip()
        if not value or value.lower() in ("none", "null"):
            return ""
        if allow_svg_data and value.startswith("data:image/svg+xml;charset=UTF-8,"):
            return value
        if any(ch in value for ch in ("\\", "\r", "\n", "\t", " ")):
            return ""
        if not value.startswith("https://"):
            return ""
        try:
            parsed = urlparse(value)
        except Exception:
            return ""
        if parsed.scheme.lower() != "https" or parsed.username or parsed.password:
            return ""
        host = (parsed.hostname or "").lower()
        if (
            host in ("discord.com", "discordapp.com", "cdn.discordapp.com", "media.discordapp.net")
            or host.endswith(".discord.com")
            or host.endswith(".discordapp.com")
            or host.endswith(".discordapp.net")
        ):
            return value
        return ""

    def _clear_clipboard_if_matches(expected_text):
        if os.name != "nt" or not expected_text:
            return
        try:
            import ctypes
            user32 = ctypes.windll.user32
            kernel32 = ctypes.windll.kernel32
            user32.OpenClipboard.argtypes = [ctypes.c_void_p]
            user32.OpenClipboard.restype = ctypes.c_int
            user32.GetClipboardData.argtypes = [ctypes.c_uint]
            user32.GetClipboardData.restype = ctypes.c_void_p
            user32.EmptyClipboard.restype = ctypes.c_int
            user32.CloseClipboard.restype = ctypes.c_int
            kernel32.GlobalLock.argtypes = [ctypes.c_void_p]
            kernel32.GlobalLock.restype = ctypes.c_void_p
            kernel32.GlobalUnlock.argtypes = [ctypes.c_void_p]
            if not user32.OpenClipboard(None):
                return
            try:
                hdata = user32.GetClipboardData(13)
                if not hdata:
                    return
                ptr = kernel32.GlobalLock(hdata)
                if not ptr:
                    return
                try:
                    current = ctypes.wstring_at(ptr)
                finally:
                    kernel32.GlobalUnlock(hdata)
                if current == expected_text:
                    user32.EmptyClipboard()
            finally:
                user32.CloseClipboard()
        except Exception:
            pass

    def copy_text_to_system_clipboard(text, auto_clear_seconds=0):
        """Copy text directly on the OS clipboard without sending secrets to WebView JS."""
        value = str(text or "")
        if not value:
            return False
        if os.name == "nt":
            try:
                import ctypes
                user32 = ctypes.windll.user32
                kernel32 = ctypes.windll.kernel32
                user32.OpenClipboard.argtypes = [ctypes.c_void_p]
                user32.OpenClipboard.restype = ctypes.c_int
                user32.EmptyClipboard.restype = ctypes.c_int
                user32.SetClipboardData.argtypes = [ctypes.c_uint, ctypes.c_void_p]
                user32.SetClipboardData.restype = ctypes.c_void_p
                user32.RegisterClipboardFormatW.argtypes = [ctypes.c_wchar_p]
                user32.RegisterClipboardFormatW.restype = ctypes.c_uint
                user32.CloseClipboard.restype = ctypes.c_int
                kernel32.GlobalAlloc.argtypes = [ctypes.c_uint, ctypes.c_size_t]
                kernel32.GlobalAlloc.restype = ctypes.c_void_p
                kernel32.GlobalLock.argtypes = [ctypes.c_void_p]
                kernel32.GlobalLock.restype = ctypes.c_void_p
                kernel32.GlobalUnlock.argtypes = [ctypes.c_void_p]
                kernel32.GlobalFree.argtypes = [ctypes.c_void_p]
                data = (value + "\0").encode("utf-16-le")
                hmem = kernel32.GlobalAlloc(0x0002, len(data))
                if not hmem:
                    return False
                ptr = kernel32.GlobalLock(hmem)
                if not ptr:
                    kernel32.GlobalFree(hmem)
                    return False
                ctypes.memmove(ptr, data, len(data))
                kernel32.GlobalUnlock(hmem)
                if not user32.OpenClipboard(None):
                    kernel32.GlobalFree(hmem)
                    return False
                try:
                    user32.EmptyClipboard()
                    if not user32.SetClipboardData(13, hmem):
                        kernel32.GlobalFree(hmem)
                        return False
                    # Exclude secret from Windows Clipboard History (Win+V), Cloud Sync, and Monitors.
                    for fmt_name, dword_bytes in (
                        ("ExcludeClipboardContentFromMonitorProcessing", b"\x01\x00\x00\x00"),
                        ("CanIncludeInClipboardHistory", b"\x00\x00\x00\x00"),
                        ("CanUploadToCloudClipboard", b"\x00\x00\x00\x00"),
                    ):
                        fmt_id = user32.RegisterClipboardFormatW(fmt_name)
                        if fmt_id:
                            fmem = kernel32.GlobalAlloc(0x0002, 4)
                            if fmem:
                                fptr = kernel32.GlobalLock(fmem)
                                if fptr:
                                    ctypes.memmove(fptr, dword_bytes, 4)
                                    kernel32.GlobalUnlock(fmem)
                                    if not user32.SetClipboardData(fmt_id, fmem):
                                        kernel32.GlobalFree(fmem)
                                else:
                                    kernel32.GlobalFree(fmem)
                finally:
                    user32.CloseClipboard()
                if auto_clear_seconds and auto_clear_seconds > 0:
                    try:
                        timer = threading.Timer(float(auto_clear_seconds), _clear_clipboard_if_matches, args=(value,))
                        timer.daemon = True
                        timer.start()
                    except Exception:
                        pass
                return True
            except Exception:
                return False
        try:
            import tkinter as tk
            root = tk.Tk()
            root.withdraw()
            root.clipboard_clear()
            root.clipboard_append(value)
            root.update()
            root.destroy()
            return True
        except Exception:
            return False

    def get_guild_icon_url(guild):
        """Return a custom guild icon or a Discord-style monogram fallback."""
        for attribute in ("icon", "display_icon", "icon_url"):
            asset = getattr(guild, attribute, None)
            asset_url = getattr(asset, "url", asset)
            safe = safe_discord_asset_url(asset_url)
            if safe:
                return safe

        guild_name = str(getattr(guild, "name", "Server") or "Server").strip()
        words = [word for word in guild_name.split() if word]
        initials = "".join(word[0] for word in words[:3]).upper() or "S"
        initials = (
            initials.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace('"', "&quot;")
        )
        hue = int(getattr(guild, "id", 0) or 0) % 360
        svg = (
            '<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 64 64">'
            f'<rect width="64" height="64" rx="18" fill="hsl({hue},32%,34%)"/>'
            f'<text x="32" y="38" text-anchor="middle" font-family="Arial,sans-serif" '
            f'font-size="20" font-weight="700" fill="white">{initials}</text></svg>'
        )
        return "data:image/svg+xml;charset=UTF-8," + quote(svg)

    def get_gateway_guild_icon_url(guild):
        """Return an icon for a guild dictionary returned by Discord's API."""
        guild_id = str(guild.get("id") or "0")
        icon_hash = str(guild.get("icon") or "")
        if icon_hash:
            extension = "gif" if icon_hash.startswith("a_") else "png"
            return f"https://cdn.discordapp.com/icons/{guild_id}/{icon_hash}.{extension}?size=64"
        guild_name = str(guild.get("name") or "Server").strip()
        words = [word for word in guild_name.split() if word]
        initials = "".join(word[0] for word in words[:3]).upper() or "S"
        initials = (
            initials.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace('"', "&quot;")
        )
        hue = int(guild_id or 0) % 360
        svg = (
            '<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 64 64">'
            f'<rect width="64" height="64" rx="18" fill="hsl({hue},32%,34%)"/>'
            f'<text x="32" y="38" text-anchor="middle" font-family="Arial,sans-serif" '
            f'font-size="20" font-weight="700" fill="white">{initials}</text></svg>'
        )
        return "data:image/svg+xml;charset=UTF-8," + quote(svg)

    def as_bool(value):
        if isinstance(value, str):
            return value.strip().lower() in ("1", "true", "yes", "on", "checked")
        return bool(value)

    def timer_minutes(value):
        try:
            number = float(value or 0)
            if not math.isfinite(number):
                return 0
            return max(0, min(120, int(number)))
        except (TypeError, ValueError):
            return 0

    def safe_create_task(coro):
        task = None
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        try:
            bot_loop = getattr(bot, "loop", None)
        except Exception:
            bot_loop = None

        try:
            if bot_loop and bot_loop.is_running():
                if running_loop is bot_loop:
                    task = bot_loop.create_task(coro)
                else:
                # Nighty may invoke UI callbacks from worker threads. Queue their work on
                # the bot loop because worker threads may not have an event loop.
                    task = asyncio.run_coroutine_threadsafe(coro, bot_loop)
            elif running_loop and running_loop.is_running():
                task = running_loop.create_task(coro)
        except Exception as e:
            print(f"[VC Manager] Could not schedule task: {sanitize_log_text(e)}", type_="ERROR")

        if task is None:
            if inspect.iscoroutine(coro):
                coro.close()
            print(
                "[VC Manager] Nighty has no running async loop. Wait for Nighty to connect, then reload the script.",
                type_="ERROR"
            )
            return None

        runtime_state["tasks"].add(task)
        if hasattr(task, "add_done_callback"):
            task.add_done_callback(lambda completed: runtime_state["tasks"].discard(completed))
        return task

    # Retire transports from the previous script generation without sending a
    # voice leave. A script reload is not an instruction to disconnect.
    async def retire_previous_client(previous_client):
        try:
            previous_client._closing = True
            for task_name in (
                "heartbeat_task",
                "listener_task",
                "reconnect_task",
                "watchdog_task",
                "_restore_task",
                "_stream_start_task",
                "_stream_ping_task",
            ):
                task = getattr(previous_client, task_name, None)
                if task and hasattr(task, "done") and not task.done():
                    task.cancel()
            previous_ws = getattr(previous_client, "ws", None)
            if previous_ws and not previous_ws.closed:
                await previous_ws.close(code=4000, message=b"Script reload")
            previous_session = getattr(previous_client, "http_session", None)
            if previous_session and not previous_session.closed:
                await previous_session.close()
            previous_tls = getattr(previous_client, "tls_session", None)
            if previous_tls is not None:
                try:
                    await previous_tls.close()
                except Exception:
                    pass
        except Exception as error:
            print(f"[VC Manager] Could not retire an old account transport: {sanitize_log_text(error)}", type_="ERROR")

    for previous_client in previous_token_clients:
        try:
            safe_create_task(retire_previous_client(previous_client))
        except Exception as e:
            print(f"[VC Manager] Could not close a stale token client: {sanitize_log_text(e)}", type_="ERROR")

    # ==================== MULTI-TOKEN CLIENT ====================

    gateway_start_lock = None
    gateway_last_start = 0.0

    async def wait_for_gateway_start_slot():
        """Space IDENTIFY sessions without holding the lock across network handshakes."""
        nonlocal gateway_start_lock, gateway_last_start
        if gateway_start_lock is None:
            gateway_start_lock = asyncio.Lock()
        async with gateway_start_lock:
            delay = 5.25 - (time.monotonic() - gateway_last_start)
            if delay > 0:
                await asyncio.sleep(delay)
            gateway_last_start = time.monotonic()

    def _resolve_live_discord_identity():
        cached = runtime_state.get("live_discord_identity")
        if isinstance(cached, dict):
            return cached
        raw_ua = ""
        chrome_major = "136"
        chrome_full = "136.0.0.0"
        build_num = 692354
        tls_target = "chrome"
        try:
            http_obj = getattr(bot, "http", None)
            if http_obj is not None:
                cand_ua = str(getattr(http_obj, "user_agent", "") or "").strip()
                if cand_ua and "Chrome/" in cand_ua:
                    raw_ua = cand_ua
                sp = getattr(http_obj, "super_properties", None)
                if isinstance(sp, dict):
                    if sp.get("browser_user_agent") and not raw_ua:
                        raw_ua = str(sp["browser_user_agent"]).strip()
                    bn = sp.get("client_build_number")
                    if isinstance(bn, int) and bn > 100000:
                        build_num = bn
                for attr in ("impersonate", "_impersonate", "tls_fingerprint", "_tls_target"):
                    val = getattr(http_obj, attr, None)
                    if isinstance(val, str) and val.strip():
                        tls_target = val.strip()
                        break
                sess = getattr(http_obj, "_HTTPClient__session", None) or getattr(http_obj, "_session", None)
                if sess is not None and tls_target == "chrome":
                    s_imp = getattr(sess, "impersonate", None)
                    if isinstance(s_imp, str) and s_imp.strip():
                        tls_target = s_imp.strip()
        except Exception:
            pass
        if raw_ua:
            m_ver = re.search(r"Chrome/(\d+)(\.[\d.]+)?", raw_ua)
            if m_ver:
                chrome_major = m_ver.group(1)
                chrome_full = f"{chrome_major}{m_ver.group(2) or '.0.0.0'}"
                if tls_target == "chrome":
                    tls_target = f"chrome{chrome_major}"
        # Keep web UA strictly a standard Chrome browser UA (never an Electron UA).
        if raw_ua and "Electron/" not in raw_ua and "discord/" not in raw_ua.lower():
            web_ua = raw_ua
        else:
            web_ua = (
                f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                f"(KHTML, like Gecko) Chrome/{chrome_full} Safari/537.36"
            )
        # Keep desktop Electron UA matched with its real embedded Chromium version (Electron 35.3.0 -> Chromium 134).
        desktop_electron = "35.3.0"
        desktop_chrome_full = "134.0.6998.205"
        desktop_chrome_major = "134"
        if raw_ua and "Electron/" in raw_ua:
            m_el = re.search(r"Electron/([\d.]+)", raw_ua)
            m_dc = re.search(r"Chrome/(\d+)(\.[\d.]+)?", raw_ua)
            if m_el and m_dc:
                desktop_electron = m_el.group(1)
                desktop_chrome_major = m_dc.group(1)
                desktop_chrome_full = f"{desktop_chrome_major}{m_dc.group(2) or '.0.0.0'}"
        try:
            tz_name = str(getattr(datetime.now().astimezone().tzinfo, "key", "") or "").strip()
            if not tz_name or "/" not in tz_name:
                tz_name = "America/New_York"
        except Exception:
            tz_name = "America/New_York"
        identity = {
            "user_agent": web_ua,
            "chrome_major": chrome_major,
            "chrome_full": chrome_full,
            "desktop_electron": desktop_electron,
            "desktop_chrome_full": desktop_chrome_full,
            "desktop_chrome_major": desktop_chrome_major,
            "client_build_number": build_num,
            "tls_target": tls_target,
            "timezone": tz_name,
        }
        runtime_state["live_discord_identity"] = identity
        return identity

    def _get_curl_cffi_async_session_cls():
        if "curl_cffi_cls" in runtime_state:
            return runtime_state["curl_cffi_cls"]
        cls = None
        try:
            from curl_cffi.requests import AsyncSession as _CurlAsyncSession
            cls = _CurlAsyncSession
        except Exception:
            cls = None
        runtime_state["curl_cffi_cls"] = cls
        return cls

    def _new_tls_rest_session():
        """Create a curl_cffi AsyncSession with Chrome TLS impersonation, or None if unavailable."""
        cls = _get_curl_cffi_async_session_cls()
        if cls is None:
            return None
        ident = _resolve_live_discord_identity()
        preferred = runtime_state.get("working_tls_target") or ident.get("tls_target") or "chrome"
        candidates = []
        for cand in (preferred, "chrome", "chrome136", "chrome131", "chrome124"):
            if cand and cand not in candidates:
                candidates.append(cand)
        for cand in candidates:
            try:
                sess = cls(impersonate=cand)
                runtime_state["working_tls_target"] = cand
                return sess
            except Exception:
                continue
        return None

    def _extract_retry_after(payload, headers_obj):
        if isinstance(payload, dict) and payload.get("retry_after") is not None:
            try:
                return max(0.0, float(payload["retry_after"]))
            except (TypeError, ValueError):
                pass
        if headers_obj is not None:
            try:
                ra_hdr = headers_obj.get("Retry-After") or headers_obj.get("retry-after")
                if ra_hdr is not None:
                    return max(0.0, float(ra_hdr))
            except (TypeError, ValueError, AttributeError):
                pass
        return None

    async def _tls_rest_call(method, url, headers, timeout_s=15, json_data=None, tls_session=None, aiohttp_session=None):
        """Perform an HTTP request using curl_cffi TLS spoofing when available, with aiohttp fallback."""
        method_l = str(method or "get").lower()
        req_kwargs = {
            "headers": headers,
            "timeout": timeout_s,
            "allow_redirects": False,
        }
        if json_data is not None:
            req_kwargs["json"] = json_data

        if tls_session is not None:
            try:
                fn = getattr(tls_session, method_l)
                resp = await fn(url, **req_kwargs)
                try:
                    payload = resp.json() if getattr(resp, "status_code", 0) != 204 else None
                except Exception:
                    payload = None
                ra = _extract_retry_after(payload, getattr(resp, "headers", None))
                return int(resp.status_code), payload, ra
            except Exception as tls_err:
                err_name = type(tls_err).__name__.lower()
                err_msg = str(tls_err).lower()
                if "impersonat" not in err_name and "impersonat" not in err_msg:
                    raise
                runtime_state["working_tls_target"] = "chrome"
                cls = _get_curl_cffi_async_session_cls()
                if cls is not None:
                    fallback_sess = None
                    try:
                        fallback_sess = cls(impersonate="chrome")
                        fn = getattr(fallback_sess, method_l)
                        resp = await fn(url, **req_kwargs)
                        try:
                            payload = resp.json() if getattr(resp, "status_code", 0) != 204 else None
                        except Exception:
                            payload = None
                        ra = _extract_retry_after(payload, getattr(resp, "headers", None))
                        return int(resp.status_code), payload, ra
                    except Exception:
                        pass
                    finally:
                        if fallback_sess is not None:
                            try:
                                await fallback_sess.close()
                            except Exception:
                                pass
        # Fallback to aiohttp when curl_cffi is not available.
        aio_kwargs = {
            "headers": headers,
            "timeout": aiohttp.ClientTimeout(total=timeout_s),
            "allow_redirects": False,
        }
        if json_data is not None:
            aio_kwargs["json"] = json_data
        if aiohttp_session is not None and not aiohttp_session.closed:
            async with getattr(aiohttp_session, method_l)(url, **aio_kwargs) as response:
                try:
                    payload = await response.json(content_type=None) if response.status != 204 else None
                except Exception:
                    payload = None
                ra = _extract_retry_after(payload, getattr(response, "headers", None))
                return int(response.status), payload, ra
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout_s)) as temp_sess:
            aio_kwargs.pop("timeout", None)
            async with getattr(temp_sess, method_l)(url, **aio_kwargs) as response:
                try:
                    payload = await response.json(content_type=None) if response.status != 204 else None
                except Exception:
                    payload = None
                ra = _extract_retry_after(payload, getattr(response, "headers", None))
                return int(response.status), payload, ra

    class _CurlWSMessage:
        __slots__ = ("type", "data")
        def __init__(self, msg_type, data=None):
            self.type = msg_type
            self.data = data

    class _CurlWSAdapter:
        """Wraps curl_cffi AsyncWebSocket to match aiohttp's WS interface for _gateway_loop."""
        def __init__(self, raw_ws):
            self._ws = raw_ws
            self.closed = False
            self.close_code = None
            self._exc = None

        def exception(self):
            return self._exc

        async def send_json(self, data):
            payload = json.dumps(data, separators=(",", ":"))
            if hasattr(self._ws, "send_str"):
                await self._ws.send_str(payload)
            else:
                await self._ws.send(payload.encode("utf-8"))

        async def close(self, code=1000, message=b""):
            if self.closed:
                return
            self.closed = True
            if self.close_code is None:
                self.close_code = code
            try:
                msg_b = message if isinstance(message, (bytes, bytearray)) else str(message or "").encode("utf-8")
                try:
                    await self._ws.close(code=code, message=bytes(msg_b))
                except TypeError:
                    try:
                        await self._ws.close(code=code)
                    except TypeError:
                        await self._ws.close()
            except Exception:
                pass

        def __aiter__(self):
            return self

        async def __anext__(self):
            buf = bytearray()
            while not self.closed:
                try:
                    item = await self._ws.recv()
                except StopAsyncIteration:
                    self.closed = True
                    self.close_code = self.close_code or getattr(self._ws, "close_code", None)
                    raise
                except Exception as err:
                    self._exc = err
                    self.closed = True
                    self.close_code = (
                        self.close_code
                        or getattr(err, "code", None)
                        or getattr(self._ws, "close_code", None)
                    )
                    return _CurlWSMessage(aiohttp.WSMsgType.ERROR, err)
                if isinstance(item, tuple) and len(item) >= 2:
                    raw, flags = item[0], int(item[1])
                else:
                    raw, flags = item, 1
                # CurlWsFlag: TEXT=1, BINARY=2, CONT=4, CLOSE=8, PING=16, PONG=32
                if flags & 8:
                    self.closed = True
                    if isinstance(raw, (bytes, bytearray)) and len(raw) >= 2:
                        self.close_code = int.from_bytes(raw[:2], "big")
                    else:
                        self.close_code = getattr(self._ws, "close_code", None)
                    raise StopAsyncIteration
                if flags & (16 | 32):
                    continue
                if raw is None or (raw == b"" and not buf and getattr(self._ws, "closed", False)):
                    self.closed = True
                    self.close_code = self.close_code or getattr(self._ws, "close_code", None)
                    raise StopAsyncIteration
                if isinstance(raw, (bytes, bytearray)):
                    buf.extend(raw)
                else:
                    buf.extend(str(raw).encode("utf-8"))
                # Reassemble multi-frame payloads (e.g. >64KB READY) while CONT bit (4) is set.
                if flags & 4:
                    continue
                text = bytes(buf).decode("utf-8", errors="replace")
                return _CurlWSMessage(aiohttp.WSMsgType.TEXT, text)
            raise StopAsyncIteration

    async def _tls_rest_get(url, headers, timeout_s=15, tls_session=None, aiohttp_session=None):
        status, payload, _ = await _tls_rest_call(
            "get",
            url,
            headers=headers,
            timeout_s=timeout_s,
            tls_session=tls_session,
            aiohttp_session=aiohttp_session,
        )
        return status, payload

    def get_client_profile(platform="desktop", client_launch_id=None, device_vendor_id=None):
        key = str(platform or "desktop").strip().lower()
        ident = _resolve_live_discord_identity()
        c_full = ident["chrome_full"]
        c_major = ident["chrome_major"]
        b_num = ident["client_build_number"]
        launch_id = str(client_launch_id or uuid.uuid4())
        if key == "web":
            return {
                "user_agent": ident["user_agent"],
                "chrome_major": c_major,
                "properties": {
                    "os": "Windows",
                    "browser": "Chrome",
                    "device": "",
                    "system_locale": "en-US",
                    "has_client_mods": False,
                    "browser_user_agent": ident["user_agent"],
                    "browser_version": c_full,
                    "os_version": "10",
                    "referrer": "",
                    "referring_domain": "",
                    "referrer_current": "",
                    "referring_domain_current": "",
                    "release_channel": "stable",
                    "client_build_number": b_num,
                    "client_event_source": None,
                    "client_launch_id": launch_id,
                },
            }
        if key == "vr":
            return {
                "user_agent": ident["user_agent"],
                "chrome_major": c_major,
                "properties": {
                    "os": "Android",
                    "browser": "Discord VR",
                    "device": "Quest",
                    "system_locale": "en-US",
                    "client_event_source": None,
                    "client_launch_id": launch_id,
                },
            }
        if key == "mobile":
            return {
                "user_agent": ident["user_agent"],
                "chrome_major": c_major,
                "properties": {
                    "os": "Android",
                    "browser": "Discord Android",
                    "device": "Pixel 9 Pro",
                    "system_locale": "en-US",
                    "device_vendor_id": str(device_vendor_id or uuid.uuid4()),
                    "client_event_source": None,
                    "client_launch_id": launch_id,
                },
            }
        d_el = ident.get("desktop_electron", "35.3.0")
        d_cfull = ident.get("desktop_chrome_full", "134.0.6998.205")
        d_cmaj = ident.get("desktop_chrome_major", "134")
        desktop_ua = (
            f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            f"(KHTML, like Gecko) discord/1.0.9195 Chrome/{d_cfull} Electron/{d_el} Safari/537.36"
        )
        return {
            "user_agent": desktop_ua,
            "chrome_major": d_cmaj,
            "properties": {
                "os": "Windows",
                "browser": "Discord Client",
                "release_channel": "stable",
                "client_version": "1.0.9195",
                "os_version": "10.0.26100",
                "os_arch": "x64",
                "app_arch": "x64",
                "system_locale": "en-US",
                "has_client_mods": False,
                "browser_user_agent": desktop_ua,
                "browser_version": d_el,
                "client_build_number": b_num,
                "native_build_number": 64231,
                "client_event_source": None,
                "client_launch_id": launch_id,
            },
        }

    def build_discord_rest_headers(token_value, platform="web", json_body=False, device_vendor_id=None, client_launch_id=None):
        """Build REST headers aligned with the curl_cffi Chrome TLS/HTTP2 fingerprint."""
        ident = _resolve_live_discord_identity()
        # Always use the live Chrome Web profile on REST so User-Agent, Sec-CH-UA,
        # and X-Super-Properties match the curl_cffi Chrome TLS fingerprint 1-to-1.
        profile = get_client_profile("web", client_launch_id=client_launch_id, device_vendor_id=device_vendor_id)
        props = dict(profile["properties"])
        super_props = base64.b64encode(
            json.dumps(props, separators=(",", ":")).encode("utf-8")
        ).decode("ascii")
        cm = profile.get("chrome_major") or ident.get("chrome_major", "136")
        headers = {
            "Authorization": token_value,
            "User-Agent": profile["user_agent"],
            "X-Super-Properties": super_props,
            "X-Discord-Locale": "en-US",
            "X-Discord-Timezone": ident.get("timezone", "America/New_York"),
            "X-Debug-Options": "bugReporterEnabled",
            "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://discord.com/channels/@me",
            "Sec-CH-UA": f'"Chromium";v="{cm}", "Not(A:Brand";v="24", "Google Chrome";v="{cm}"',
            "Sec-CH-UA-Mobile": "?0",
            "Sec-CH-UA-Platform": '"Windows"',
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-origin",
        }
        if json_body:
            headers["Origin"] = "https://discord.com"
            headers["Content-Type"] = "application/json"
        return headers

    async def verify_discord_token(token_value, platform="desktop", device_vendor_id=None, client_launch_id=None):
        """Verify a Discord token via REST with TLS spoofing before saving or opening a gateway."""
        headers = build_discord_rest_headers(
            token_value,
            platform=platform,
            device_vendor_id=device_vendor_id,
            client_launch_id=client_launch_id,
        )
        tls_sess = _new_tls_rest_session()
        runtime_state["last_verify_retry_after"] = 0.0
        try:
            status, payload, retry_after = await _tls_rest_call(
                "get",
                "https://discord.com/api/v9/users/@me",
                headers=headers,
                timeout_s=12,
                tls_session=tls_sess,
            )
            if status == 200 and isinstance(payload, dict) and payload.get("id"):
                if payload.get("bot"):
                    return False, None, "Bot tokens are not supported. Paste a Discord user account token."
                return True, payload, ""
            if status == 401:
                return False, None, (
                    "Discord rejected this token. Check that you copied the full user token with no extra characters."
                )
            if status == 403:
                return False, None, GatewayVoiceClient._api_error_message(403, payload, "verify this account")
            if status == 429:
                runtime_state["last_verify_retry_after"] = float(retry_after or 5.0)
                return False, None, "Discord rate-limited token verification. Wait a minute and try again."
            return False, None, GatewayVoiceClient._api_error_message(status, payload, "verify this account")
        except (asyncio.TimeoutError, TimeoutError):
            return False, None, "Discord did not answer the token check. Check your connection and try again."
        except Exception as error:
            print(f"[VC Manager] Token verification failed: {sanitize_log_text(error)}", type_="ERROR")
            return False, None, "Could not reach Discord to verify this token. Check your connection, VPN, or firewall."
        finally:
            if tls_sess is not None:
                try:
                    await tls_sess.close()
                except Exception:
                    pass

    class GatewayVoiceClient:
        def __init__(
            self,
            token,
            name="Token",
            record_id=None,
            platform="web",
            presence_status="online",
            auto_reconnect_override=None,
            lock_channel=False,
            device_vendor_id=None,
            client_launch_id=None,
        ):
            self.token = token.strip()
            self.name = name
            self.record_id = str(record_id or "")
            self.platform = str(platform or "web").strip().lower()
            if self.platform not in ("desktop", "web", "mobile", "vr"):
                self.platform = "web"
            self.presence_status = str(presence_status or "online").strip().lower()
            if self.presence_status not in ("online", "idle", "dnd", "invisible"):
                self.presence_status = "online"
            self.auto_reconnect_override = (
                bool(auto_reconnect_override) if auto_reconnect_override is not None else None
            )
            self.lock_channel = bool(lock_channel)
            self.device_vendor_id = str(device_vendor_id or uuid.uuid4())
            self.client_launch_id = str(client_launch_id or uuid.uuid4())
            self._unauth_drops = 0
            self._identify_times = []
            self._ready_at = 0.0
            self._last_anti_move_at = 0.0
            self.ws = None
            self.http_session = None
            self.tls_session = None
            self._tls_target = None
            self.session_id = None
            self.resume_gateway_url = None
            self.user_id = None
            self.username = ""
            self.avatar_url = ""
            self.sequence = None
            self.current_guild_id = None
            self.current_channel_id = None
            self.is_in_vc = False
            self.is_muted = False
            self.is_deafened = False
            self.is_streaming = False
            self.is_camera_on = False
            self.listener_task = None
            self.heartbeat_task = None
            self.reconnect_task = None
            self.watchdog_task = None
            self._closing = False
            self._starting = False
            self._reconnect_attempts = 0
            self._retry_delay = None
            self._resume_on_hello = False
            self._gateway_generation = 0
            self._authenticated_generation = 0
            self._gateway_ready = asyncio.Event()
            self._heartbeat_acknowledged = True
            self._heartbeat_interval_s = 41.25
            self._last_heartbeat_sent_at = 0.0
            self._last_heartbeat_ack_at = 0.0
            self.latency_ms = None
            self._restore_task = None
            self._stream_start_task = None
            self._stream_start_target = None
            self._terminal_failure = False
            self._unexpected_voice_losses = 0
            self._last_logged_error = ""
            self._last_transport_error = ""
            self.desired_guild_id = None
            self.desired_channel_id = None
            self.desired_muted = False
            self.desired_deafened = False
            self.desired_streaming = False
            self.desired_camera = False
            self.voice_session_started_at = None
            self.voice_session_guild_id = None
            self.voice_session_channel_id = None
            self.watching_stream_key = None
            self.watching_streamer_id = None
            self.watching_streamer_name = ""
            self._stream_ping_task = None
            self._last_auto_view_at = 0.0
            self._stream_lock = asyncio.Lock()
            self._channel_streamers = {}
            self._streamer_channel = {}
            self.guild_cache = []
            self.channel_cache = {}
            self.status = "Starting"
            self.last_error = ""

        def _effective_auto_reconnect(self):
            if self.auto_reconnect_override is not None:
                return bool(self.auto_reconnect_override)
            return bool(is_alt_auto_reconnect)

        def _can_auto_reconnect(self):
            return (
                self._effective_auto_reconnect()
                and not self._closing
                and not self._terminal_failure
                and not runtime_state.get("closed", False)
            )

        def _effective_lock_channel(self):
            return bool(self.lock_channel or is_lock_channel)

        async def set_presence(self, status_value):
            status_clean = str(status_value or "online").strip().lower()
            if status_clean not in ("online", "idle", "dnd", "invisible"):
                return False
            self.presence_status = status_clean
            update_saved_token(self.record_id, presence_status=status_clean)
            if self.ws and not self.ws.closed:
                try:
                    await self.ws.send_json({
                        "op": 3,
                        "d": {
                            "since": int(time.time() * 1000) if status_clean == "idle" else 0,
                            "activities": [],
                            "status": status_clean,
                            "afk": status_clean == "idle",
                        },
                    })
                except Exception as err:
                    print(f"[VC Manager] Presence update failed for {self.name}: {sanitize_log_text(err)}", type_="ERROR")
                    return False
            self._refresh_row()
            return True

        async def set_platform(self, platform_value):
            """Platform stays locked after adding an account to prevent Discord session-hijack revocations."""
            return False

        def _ingest_guild_payload(self, guild_obj):
            if not isinstance(guild_obj, dict) or not guild_obj.get("id") or guild_obj.get("unavailable"):
                return
            gid = str(guild_obj["id"])
            props = guild_obj.get("properties") if isinstance(guild_obj.get("properties"), dict) else guild_obj
            gname = str(props.get("name") or guild_obj.get("name") or "Unnamed server")
            gicon = str(props.get("icon") or guild_obj.get("icon") or "")
            existing = {g["id"]: g for g in self.guild_cache if isinstance(g, dict) and g.get("id")}
            existing[gid] = {"id": gid, "name": gname, "icon": gicon}
            self.guild_cache = sorted(existing.values(), key=lambda item: item["name"].casefold())

            raw_channels = guild_obj.get("channels")
            if isinstance(raw_channels, list):
                vcs = []
                for ch in raw_channels:
                    if not isinstance(ch, dict) or int(ch.get("type", -1)) not in (2, 13):
                        continue
                    vcs.append({
                        "id": str(ch.get("id")),
                        "name": str(ch.get("name") or "Voice channel"),
                        "position": int(ch.get("position", 0) or 0),
                        "user_limit": int(ch.get("user_limit", 0) or 0),
                    })
                vcs.sort(key=lambda item: (item["position"], item["name"].casefold()))
                self.channel_cache[gid] = vcs

            if isinstance(guild_obj.get("voice_states"), list):
                for old_ch in self.channel_cache.get(gid, []):
                    old_cid = str(old_ch.get("id") or "")
                    if old_cid:
                        for stale_uid in self._channel_streamers.pop(old_cid, ()):
                            if self._streamer_channel.get(stale_uid) == old_cid:
                                self._streamer_channel.pop(stale_uid, None)
                for vs in guild_obj["voice_states"]:
                    if not isinstance(vs, dict):
                        continue
                    vs_uid = str(vs.get("user_id") or "")
                    cid = vs.get("channel_id")
                    if cid and vs_uid and vs.get("self_stream"):
                        cid_str = str(cid)
                        self._channel_streamers.setdefault(cid_str, set()).add(vs_uid)
                        self._streamer_channel[vs_uid] = cid_str
                    if self.user_id and vs_uid == self.user_id:
                        if cid:
                            self.is_in_vc = True
                            self.current_guild_id = gid
                            self.current_channel_id = str(cid)
                            self.is_muted = bool(vs.get("self_mute", False))
                            self.is_deafened = bool(vs.get("self_deaf", False))
                            self.is_streaming = bool(vs.get("self_stream", False))
                            self.is_camera_on = bool(vs.get("self_video", False))
                            self._begin_voice_session(gid, str(cid))

        async def force_reconnect(self):
            """Force a fresh gateway connection with a clean close and cooldown."""
            self._terminal_failure = False
            self._reconnect_attempts = 0
            self._unauth_drops = 0
            self._clear_gateway_session()
            if self.reconnect_task and not self.reconnect_task.done():
                self.reconnect_task.cancel()
            self.reconnect_task = None
            old_ws = self.ws
            had_ws = bool(old_ws and not old_ws.closed)
            if had_ws:
                try:
                    await old_ws.close(code=1000, message=b"Manual reconnect")
                except Exception:
                    pass
            if self.ws is old_ws:
                self.ws = None
            if had_ws:
                await asyncio.sleep(2.0)
            return await self.start_gateway()

        def _voice_target_names(self, guild_id, channel_id):
            guild_name = str(guild_id or "Server")
            channel_name = str(channel_id or "Channel")
            for guild in self.guild_cache:
                if str(guild.get("id") or "") == str(guild_id or ""):
                    guild_name = str(guild.get("name") or guild_name)
                    break
            for channel in self.channel_cache.get(str(guild_id or ""), []):
                if str(channel.get("id") or "") == str(channel_id or ""):
                    channel_name = str(channel.get("name") or channel_name)
                    break
            return guild_name, channel_name

        def _begin_voice_session(self, guild_id, channel_id):
            if not guild_id or not channel_id:
                return
            if (
                self.voice_session_started_at
                and self.voice_session_guild_id == str(guild_id)
                and self.voice_session_channel_id == str(channel_id)
            ):
                return
            if self.voice_session_started_at:
                self._finish_voice_session("Moved")
            self.voice_session_started_at = datetime.now()
            self.voice_session_guild_id = str(guild_id)
            self.voice_session_channel_id = str(channel_id)

        def _finish_voice_session(self, reason="Left"):
            if not self.voice_session_started_at:
                return False
            ended_at = datetime.now()
            duration = max(0.0, (ended_at - self.voice_session_started_at).total_seconds())
            guild_id = self.voice_session_guild_id
            channel_id = self.voice_session_channel_id
            guild_name, channel_name = self._voice_target_names(guild_id, channel_id)
            session = {
                "guild_id": guild_id,
                "guild_name": guild_name,
                "channel_id": channel_id,
                "channel_name": channel_name,
                "start_time": self.voice_session_started_at.isoformat(),
                "end_time": ended_at.isoformat(),
                "duration_seconds": duration,
                "reason": str(reason or "Left"),
            }
            self.voice_session_started_at = None
            self.voice_session_guild_id = None
            self.voice_session_channel_id = None
            return record_token_session(self.record_id, session)

        def _refresh_row(self):
            try:
                if ui_refs:
                    update_token_table_rows()
            except (NameError, RuntimeError):
                pass

        def _set_status(self, status, error=""):
            self.status = str(status or "Idle")
            self.last_error = str(error or "")
            if self.last_error and self.last_error != self._last_logged_error:
                print(f"[VC Manager] {self.name}: {sanitize_log_text(self.last_error)}", type_="ERROR")
                self._last_logged_error = self.last_error
            elif not self.last_error and self.status in ("Ready", "Connected"):
                self._last_logged_error = ""
                self._last_transport_error = ""
            self._refresh_row()

        @staticmethod
        def _normalise_close_code(close_code):
            """Return aiohttp close enums and integers as a plain integer."""
            value = getattr(close_code, "value", close_code)
            try:
                return int(value) if value is not None else None
            except (TypeError, ValueError):
                return None

        @staticmethod
        def _normalise_gateway_base(value):
            """Accept only Discord-owned secure Gateway endpoints."""
            raw = str(value or "").strip()
            if not raw:
                return "wss://gateway.discord.gg"
            try:
                parsed = urlparse(raw if "://" in raw else f"wss://{raw}")
                hostname = str(parsed.hostname or "").lower().rstrip(".")
                if (
                    parsed.scheme.lower() != "wss"
                    or parsed.username is not None
                    or parsed.password is not None
                    or parsed.port not in (None, 443)
                    or str(parsed.path or "") not in ("", "/")
                    or not re.fullmatch(r"gateway(?:-[a-z0-9-]+)?\.discord\.gg", hostname)
                ):
                    return "wss://gateway.discord.gg"
                return f"wss://{hostname}"
            except (TypeError, ValueError):
                return "wss://gateway.discord.gg"

        def _clear_gateway_session(self):
            """Forget an expired session so the next connection identifies cleanly."""
            self.session_id = None
            self.sequence = None
            self.resume_gateway_url = None
            self._resume_on_hello = False

        def _gateway_transport_alive(self):
            listener_alive = bool(self.listener_task and not self.listener_task.done())
            return bool(self.ws and not self.ws.closed and listener_alive)

        @staticmethod
        def _new_http_session():
            """Create a session whose lifetime is not capped by an HTTP total timeout."""
            timeout = aiohttp.ClientTimeout(
                total=None,
                sock_connect=20,
                sock_read=None,
            )
            return aiohttp.ClientSession(timeout=timeout)

        def _gateway_close_details(self, close_code):
            close_code = self._normalise_close_code(close_code)
            explanations = {
                1006: (
                    "Gateway reconnecting",
                    "The Discord connection dropped (code 1006). VC Manager will open a fresh session.",
                    True,
                    5,
                ),
                4000: ("Gateway disconnected", "Discord reported an unknown gateway error. VC Manager will retry.", True, None),
                4001: ("Gateway reconnecting", "Discord rejected a gateway operation. VC Manager will open a fresh session.", True, 8),
                4002: ("Gateway reconnecting", "Discord could not decode a gateway payload. VC Manager will open a fresh session.", True, 8),
                4003: ("Gateway reconnecting", "Discord received voice data before login completed. VC Manager will retry.", True, 8),
                4004: ("Token rejected", "Discord rejected this token. Remove the account, copy a fresh token, and add it again.", False, None),
                4005: ("Gateway reconnecting", "Discord detected a duplicate login attempt. VC Manager will retry after a cooldown.", True, 12),
                4007: ("Gateway reconnecting", "Discord rejected the previous sequence. VC Manager will open a fresh session.", True, 8),
                4008: ("Rate limited", "Discord rate-limited this account's gateway. VC Manager will wait five minutes before retrying.", True, 300),
                4009: ("Gateway reconnecting", "The Discord gateway session timed out. VC Manager will open a fresh session.", True, 8),
                4010: ("Gateway rejected", "Discord rejected the gateway shard configuration. Reload the updated script.", False, None),
                4011: ("Gateway rejected", "Discord requires sharding for this account session, which VC Manager cannot provide.", False, None),
                4012: ("Gateway rejected", "Discord rejected the Gateway API version. Update VC Manager before trying again.", False, None),
                4013: ("Gateway rejected", "Discord rejected the gateway intents. Reload the updated script.", False, None),
                4014: ("Gateway rejected", "Discord disallowed the requested gateway intents. Reload the updated script.", False, None),
            }
            if close_code in explanations:
                return explanations[close_code]
            code_text = str(close_code) if close_code is not None else "unknown"
            return (
                "Gateway disconnected",
                f"The Discord gateway closed with code {code_text}. VC Manager will retry with a fresh session.",
                True,
                None,
            )

        @staticmethod
        def _api_error_message(status, payload=None, operation="contact Discord"):
            payload = payload if isinstance(payload, dict) else {}
            api_message = str(payload.get("message") or "").strip()
            api_code = payload.get("code")
            if status == 401:
                return (
                    "Discord rejected this token. It may be expired, reset, or malformed. "
                    "Remove the account and add a fresh token. VC Manager will not retry it."
                )
            if status == 403:
                details = f" Discord said: {api_message}." if api_message else ""
                if api_code in (40002, 40003) or "verify" in api_message.lower():
                    return (
                        "Discord requires email, phone, or account verification before this account can continue. "
                        "Complete the check in Discord, then reconnect the account." + details
                    )
                return (
                    f"This account is not allowed to {operation}. Check its server membership, timeout state, "
                    f"and channel permissions.{details}"
                )
            if status == 429:
                return "Discord rate-limited this account. VC Manager paused requests; wait before trying again."
            if status >= 500:
                return "Discord is unavailable right now. VC Manager will retry after a cooldown."
            details = f" Discord said: {api_message}." if api_message else ""
            return f"Discord returned HTTP {status} while trying to {operation}.{details}"

        async def _ensure_tls_session(self):
            desired_target = runtime_state.get("working_tls_target")
            if self.tls_session is not None:
                is_closed = bool(getattr(self.tls_session, "_closed", False) or getattr(self.tls_session, "closed", False))
                target_changed = bool(desired_target and self._tls_target and desired_target != self._tls_target)
                if is_closed or target_changed:
                    try:
                        await self.tls_session.close()
                    except Exception:
                        pass
                    self.tls_session = None
                    self._tls_target = None
            if self.tls_session is None:
                self.tls_session = _new_tls_rest_session()
                self._tls_target = runtime_state.get("working_tls_target")
            return self.tls_session

        async def _api_get(self, path, operation, attempts=2):
            if self._terminal_failure:
                return None
            tls_sess = await self._ensure_tls_session()
            if tls_sess is None and (self.http_session is None or self.http_session.closed):
                self.http_session = self._new_http_session()
            url = f"https://discord.com/api/v9{path}"
            headers = build_discord_rest_headers(
                self.token,
                platform=self.platform,
                device_vendor_id=self.device_vendor_id,
                client_launch_id=self.client_launch_id,
            )
            for attempt in range(max(1, attempts)):
                try:
                    status, payload, retry_after = await _tls_rest_call(
                        "get",
                        url,
                        headers=headers,
                        timeout_s=15,
                        tls_session=tls_sess,
                        aiohttp_session=self.http_session,
                    )
                    if status == 200:
                        return payload
                    error = self._api_error_message(status, payload, operation)
                    if status == 401:
                        self._terminal_failure = True
                        self._set_status("Token rejected", error)
                        return None
                    if status == 429 and attempt + 1 < attempts:
                        ra = float(retry_after) if retry_after is not None else 2.0
                        if ra > 15.0:
                            self._set_status("Rate limited", error)
                            return None
                        await asyncio.sleep(max(ra, 1.0))
                        continue
                    self._set_status("Request blocked" if status == 403 else "Request failed", error)
                    return None
                except (asyncio.TimeoutError, TimeoutError):
                    if attempt + 1 >= attempts:
                        self._set_status("Request timed out", f"Discord did not answer while trying to {operation}. Check the connection and try again.")
                except Exception as error:
                    if attempt + 1 >= attempts:
                        print(f"[VC Manager] {self.name} API transport error: {type(error).__name__}: {sanitize_log_text(error)}", type_="ERROR")
                        self._set_status("Network error", f"Nighty could not {operation}. Check the connection, VPN, or firewall.")
                if attempt + 1 < attempts:
                    await asyncio.sleep(2 + attempt * 2)
            return None

        async def fetch_guilds(self, force=False):
            if self.guild_cache and not force:
                return list(self.guild_cache)
            payload = await self._api_get("/users/@me/guilds?with_counts=true", "load this account's servers")
            if not isinstance(payload, list):
                return []
            guilds = []
            for guild in payload:
                if not isinstance(guild, dict) or not guild.get("id"):
                    continue
                guilds.append({
                    "id": str(guild["id"]),
                    "name": str(guild.get("name") or "Unnamed server"),
                    "icon": str(guild.get("icon") or ""),
                })
            guilds.sort(key=lambda item: item["name"].casefold())
            self.guild_cache = guilds
            return list(guilds)

        async def fetch_voice_channels(self, guild_id, force=False):
            guild_id = str(guild_id or "").strip()
            if not is_valid_snowflake(guild_id):
                return []
            if guild_id in self.channel_cache and not force:
                return list(self.channel_cache[guild_id])
            payload = await self._api_get(f"/guilds/{guild_id}/channels", "load this server's voice channels")
            if not isinstance(payload, list):
                return []
            channels = []
            for channel in payload:
                if not isinstance(channel, dict) or int(channel.get("type", -1)) not in (2, 13):
                    continue
                channels.append({
                    "id": str(channel.get("id")),
                    "name": str(channel.get("name") or "Voice channel"),
                    "position": int(channel.get("position", 0) or 0),
                    "user_limit": int(channel.get("user_limit", 0) or 0),
                })
            channels.sort(key=lambda item: (item["position"], item["name"].casefold()))
            self.channel_cache[guild_id] = channels
            return list(channels)

        def set_desired_voice(self, guild_id, channel_id, mute=False, deaf=False, stream=False, video=False):
            self.desired_guild_id = str(guild_id) if guild_id else None
            self.desired_channel_id = str(channel_id) if channel_id else None
            self.desired_muted = bool(mute)
            self.desired_deafened = bool(deaf)
            self.desired_streaming = bool(stream)
            self.desired_camera = bool(video)

        def clear_desired_voice(self):
            self.desired_guild_id = None
            self.desired_channel_id = None
            self._unexpected_voice_losses = 0
            if self._restore_task and not self._restore_task.done():
                self._restore_task.cancel()
            self._restore_task = None
            if self._stream_start_task and not self._stream_start_task.done():
                self._stream_start_task.cancel()
            self._stream_start_task = None
            self._stream_start_target = None

        def _schedule_stream_start(self):
            if not self.desired_streaming or not self.desired_channel_id:
                return None
            target = (self.desired_guild_id, self.desired_channel_id)
            if self._stream_start_task and not self._stream_start_task.done():
                if self._stream_start_target == target:
                    return self._stream_start_task
                self._stream_start_task.cancel()
            guild_id = self.desired_guild_id
            channel_id = self.desired_channel_id
            generation = self._gateway_generation

            async def start_after_join():
                try:
                    await asyncio.sleep(4)
                    if (
                        self._closing or not self.desired_streaming
                        or self._gateway_generation != generation
                        or self.current_guild_id != guild_id
                        or self.current_channel_id != channel_id
                        or not self.ws or self.ws.closed
                    ):
                        return
                    await self.ws.send_json({
                        "op": 18,
                        "d": {
                            "type": "guild", "guild_id": guild_id,
                            "channel_id": channel_id, "preferred_region": None,
                        },
                    })
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    print(f"[VC Manager] Could not restore screen share for {self.name}: {sanitize_log_text(error)}", type_="ERROR")

            self._stream_start_task = safe_create_task(start_after_join())
            self._stream_start_target = target
            return self._stream_start_task

        async def _channel_access_error(self, channel_id):
            """Return a plain-language channel access error, or an empty string."""
            cid_str = str(channel_id or "").strip()
            for ch_list in self.channel_cache.values():
                if any(str(ch.get("id") or "") == cid_str for ch in ch_list):
                    return ""
            try:
                tls_sess = await self._ensure_tls_session()
                if tls_sess is None and (self.http_session is None or self.http_session.closed):
                    self.http_session = self._new_http_session()
                url = f"https://discord.com/api/v9/channels/{int(channel_id)}"
                headers = build_discord_rest_headers(
                    self.token,
                    platform=self.platform,
                    device_vendor_id=self.device_vendor_id,
                    client_launch_id=self.client_launch_id,
                )

                for attempt in range(2):
                    status, payload, retry_after = await _tls_rest_call(
                        "get",
                        url,
                        headers=headers,
                        timeout_s=10,
                        tls_session=tls_sess,
                        aiohttp_session=self.http_session,
                    )
                    if status == 200:
                        return ""
                    if status == 401:
                        self._terminal_failure = True
                        return self._api_error_message(401, payload, "open the selected voice channel")
                    if status == 403:
                        return self._api_error_message(403, payload, "open the selected voice channel")
                    if status == 404:
                        return "This account cannot access the selected channel. Check its server membership and channel permissions."
                    if status == 429:
                        ra = float(retry_after) if retry_after is not None else 1.0
                        if attempt == 0 and ra <= 5.0:
                            await asyncio.sleep(max(ra, 0.5))
                            continue
                        return "Discord rate-limited this account. VC Manager paused the request. Wait a few minutes, then try again."
                    return self._api_error_message(status, payload, "open the selected voice channel")
            except (asyncio.TimeoutError, TimeoutError):
                return "Discord did not answer the channel check. Check your connection and try again."
            except Exception as e:
                print(f"[VC Manager] Could not check channel access for {self.name}: {sanitize_log_text(e)}", type_="ERROR")
                return "The channel check failed. Open the Nighty console for the technical error."
            return ""

        async def _send_gateway_login(self, gateway_ws):
            if self._resume_on_hello and self.session_id and self.sequence is not None:
                await gateway_ws.send_json({
                    "op": 6,
                    "d": {
                        "token": self.token,
                        "session_id": self.session_id,
                        "seq": self.sequence,
                    },
                })
                return
            now_m = time.monotonic()
            self._identify_times = [t_i for t_i in self._identify_times if (now_m - t_i) < 300.0]
            if len(self._identify_times) >= 4:
                self._set_status(
                    "Identify cooldown",
                    "Paused sign-in for 5 minutes to protect this token from Discord IDENTIFY limits.",
                )
                try:
                    await gateway_ws.close(code=1000, message=b"Identify circuit breaker")
                except Exception:
                    pass
                return
            self._identify_times.append(now_m)
            profile = get_client_profile(
                self.platform,
                client_launch_id=self.client_launch_id,
                device_vendor_id=self.device_vendor_id,
            )
            ident_props = dict(profile["properties"])
            await gateway_ws.send_json({
                "op": 2,
                "d": {
                    "token": self.token,
                    "capabilities": 30717,
                    "properties": ident_props,
                    "presence": {
                        "status": self.presence_status,
                        "since": int(time.time() * 1000) if self.presence_status == "idle" else 0,
                        "activities": [],
                        "afk": self.presence_status == "idle",
                    },
                    "compress": False,
                    "client_state": {
                        "guild_versions": {},
                    },
                },
            })

        def _sync_voice_from_primary_cache(self, guild_id=None, channel_id=None):
            """Check Nighty's live guild _voice_states cache to see if this alt is already in VC."""
            uid = str(self.user_id or "").strip()
            gid = str(guild_id or self.desired_guild_id or self.current_guild_id or "").strip()
            if not uid or not uid.isdigit() or not gid or not gid.isdigit():
                return False
            try:
                guild = bot.get_guild(int(gid))
                if not guild:
                    return False
                vmap = getattr(guild, "_voice_states", None)
                if not isinstance(vmap, dict):
                    return False
                vs = vmap.get(int(uid)) or vmap.get(uid)
                if not vs:
                    return False
                sc = getattr(vs, "channel", None)
                sc_id = getattr(sc, "id", None)
                if sc_id is None:
                    sc_id = getattr(vs, "channel_id", None)
                if not sc_id:
                    return False
                sc_id_s = str(sc_id)
                if channel_id and sc_id_s != str(channel_id):
                    return False
                if self.current_channel_id and str(self.current_channel_id) != sc_id_s:
                    self._clear_watched_stream()
                self.is_in_vc = True
                self.current_guild_id = gid
                self.current_channel_id = sc_id_s
                self.is_muted = bool(getattr(vs, "self_mute", self.is_muted))
                self.is_deafened = bool(getattr(vs, "self_deaf", self.is_deafened))
                self.is_streaming = bool(getattr(vs, "self_stream", False) or getattr(vs, "streaming", False))
                self.is_camera_on = bool(getattr(vs, "self_video", self.is_camera_on))
                self._begin_voice_session(gid, sc_id_s)
                self._set_status("Connected")
                return True
            except Exception:
                return False

        async def _restore_desired_voice(self):
            if (
                self._closing
                or not self.desired_guild_id
                or not self.desired_channel_id
                or not self.ws
                or self.ws.closed
            ):
                return False
            if self.is_in_vc and self.current_channel_id == self.desired_channel_id:
                return True
            if self._sync_voice_from_primary_cache(self.desired_guild_id, self.desired_channel_id):
                if self.desired_streaming and not self.is_streaming:
                    self._schedule_stream_start()
                return True
            access_error = await self._channel_access_error(self.desired_channel_id)
            if access_error:
                self._set_status("Cannot rejoin", access_error)
                return False
            self._set_status("Restoring voice")
            try:
                await self.ws.send_json({
                    "op": 4,
                    "d": {
                        "guild_id": self.desired_guild_id,
                        "channel_id": self.desired_channel_id,
                        "self_mute": self.desired_muted,
                        "self_deaf": self.desired_deafened,
                        "self_video": self.desired_camera,
                    },
                })
                return True
            except Exception as error:
                print(f"[VC Manager] Could not restore voice for {self.name}: {sanitize_log_text(error)}", type_="ERROR")
                self._set_status("Rejoin failed", "Discord did not accept the voice restore request. VC Manager will keep retrying with a longer delay until you press Leave.")
                return False

        def _schedule_voice_restore(self, initial_delay=0, force=False):
            def can_retry():
                return (force and self._effective_lock_channel()) or self._can_auto_reconnect()

            if (
                not can_retry()
                or self._closing
                or self._terminal_failure
                or runtime_state.get("closed", False)
                or not self.desired_channel_id
            ):
                return None
            existing = self._restore_task
            if existing and not existing.done():
                return existing
            expected_channel = self.desired_channel_id

            async def restore_until_connected():
                wait_seconds = max(float(initial_delay or 0), 0.0)
                attempts = 0
                while (
                    can_retry()
                    and not self._closing
                    and not self._terminal_failure
                    and not runtime_state.get("closed", False)
                    and self.desired_channel_id == expected_channel
                ):
                    if wait_seconds:
                        await asyncio.sleep(wait_seconds)
                    if not can_retry() or self._closing or self._terminal_failure or runtime_state.get("closed", False) or self.desired_channel_id != expected_channel:
                        return
                    if (self.is_in_vc and self.current_channel_id == expected_channel) or self._sync_voice_from_primary_cache(self.desired_guild_id, expected_channel):
                        if self.desired_streaming and not self.is_streaming:
                            self._schedule_stream_start()
                        return
                    if not self._gateway_transport_alive():
                        self._schedule_reconnect(0)
                        return
                    restored = await self._restore_desired_voice()
                    if not restored and self.status == "Cannot rejoin":
                        return
                    for _ in range(25):
                        if (self.is_in_vc and self.current_channel_id == expected_channel) or self._sync_voice_from_primary_cache(self.desired_guild_id, expected_channel):
                            if self.desired_streaming and not self.is_streaming:
                                self._schedule_stream_start()
                            return
                        if not can_retry() or self._closing or self._terminal_failure or runtime_state.get("closed", False) or self.desired_channel_id != expected_channel:
                            return
                        await asyncio.sleep(0.2)
                    attempts += 1
                    wait_seconds = min(5 * (2 ** min(attempts - 1, 4)), 120)
                    self._set_status(
                        "Voice reconnecting",
                        f"Retrying voice join in {wait_seconds}s unless you press Leave.",
                    )

            self._restore_task = safe_create_task(restore_until_connected())
            return self._restore_task

        def _schedule_reconnect(self, delay=None):
            if not self._can_auto_reconnect():
                return None
            existing = self.reconnect_task
            if existing and not existing.done():
                return existing

            async def reconnect_until_open():
                next_delay = max(float(delay or 0), 0.0)
                while self._can_auto_reconnect():
                    if next_delay:
                        await asyncio.sleep(next_delay)
                    if not self._can_auto_reconnect():
                        return
                    if await self.start_gateway():
                        return
                    self._reconnect_attempts += 1
                    base_delay = min(3 * (2 ** min(self._reconnect_attempts - 1, 5)), 180)
                    next_delay = base_delay + random.uniform(0.0, min(4.0, base_delay * 0.15))

            self.reconnect_task = safe_create_task(reconnect_until_open())
            return self.reconnect_task

        def _ensure_watchdog(self):
            existing = self.watchdog_task
            if existing and not existing.done():
                return existing

            async def gateway_watchdog():
                while not self._closing and not self._terminal_failure and not runtime_state.get("closed", False):
                    await asyncio.sleep(15)
                    if self._closing or self._terminal_failure or runtime_state.get("closed", False):
                        return

                    if not self._can_auto_reconnect():
                        continue

                    # Detect zombie sockets where a heartbeat went unacknowledged too long
                    if (
                        self._gateway_transport_alive()
                        and not self._heartbeat_acknowledged
                        and self._last_heartbeat_sent_at > 0
                        and (time.monotonic() - self._last_heartbeat_sent_at) > max(self._heartbeat_interval_s * 1.75, 45.0)
                    ):
                        zombie_ws = self.ws
                        self._set_status(
                            "Reconnecting",
                            "Gateway heartbeat stalled. Opening a fresh connection.",
                        )
                        if zombie_ws and not zombie_ws.closed:
                            try:
                                await zombie_ws.close(code=4000, message=b"Watchdog heartbeat timeout")
                            except Exception:
                                pass
                        if self.ws is zombie_ws:
                            self.ws = None
                        self._schedule_reconnect(1)
                        continue

                    if not self._gateway_transport_alive():
                        stale_ws = self.ws
                        if stale_ws and not stale_ws.closed:
                            try:
                                await stale_ws.close(code=4000)
                            except Exception as error:
                                print(
                                    f"[VC Manager] Could not close stale gateway for {self.name}: {sanitize_log_text(error)}",
                                    type_="ERROR",
                                )
                        if self.ws is stale_ws:
                            self.ws = None
                        self._schedule_reconnect(0)
                        continue

                    if (
                        self.desired_channel_id
                        and (
                            not self.is_in_vc
                            or (self._effective_lock_channel() and self.current_channel_id != self.desired_channel_id)
                        )
                    ):
                        self._schedule_voice_restore(0)

            self.watchdog_task = safe_create_task(gateway_watchdog())
            return self.watchdog_task

        async def start_gateway(self):
            if self._closing or self._terminal_failure or runtime_state.get("closed", False):
                return False
            self._ensure_watchdog()
            if self._gateway_transport_alive():
                return True
            if self.ws and not self.ws.closed:
                stale_ws = self.ws
                try:
                    await stale_ws.close(code=4000)
                except Exception as error:
                    print(f"[VC Manager] Could not reset stale gateway for {self.name}: {sanitize_log_text(error)}", type_="ERROR")
                if self.ws is stale_ws:
                    self.ws = None
            if self._starting:
                for _ in range(150):
                    await asyncio.sleep(0.1)
                    if self._gateway_transport_alive():
                        return True
                    if not self._starting:
                        break
                return self._gateway_transport_alive()
            self._starting = True
            try:
                self._set_status("Connecting")
                if self.http_session is None or self.http_session.closed:
                    self.http_session = self._new_http_session()
                self._resume_on_hello = bool(self.session_id and self.sequence is not None)
                await wait_for_gateway_start_slot()
                if self._closing or runtime_state.get("closed", False):
                    return False
                # Discord starts an opcode heartbeat after HELLO. Disable aiohttp's
                # WebSocket ping timer because zero can trigger a timeout at once.
                # Limit the opening handshake with asyncio.wait_for; some aiohttp
                # builds treat ws_connect's numeric timeout as a receive timeout.
                resume_base = self._normalise_gateway_base(self.resume_gateway_url)
                gateway_bases = [resume_base]
                generic_base = "wss://gateway.discord.gg"
                if resume_base != generic_base:
                    gateway_bases.append(generic_base)

                connection_error = None
                self.ws = None
                # Keep WebSocket HTTP Upgrade headers aligned with the curl_cffi Chrome TLS fingerprint.
                ws_web_profile = get_client_profile("web", client_launch_id=self.client_launch_id, device_vendor_id=self.device_vendor_id)
                ws_headers = {
                    "User-Agent": ws_web_profile["user_agent"],
                    "Origin": "https://discord.com",
                    "Accept-Language": "en-US,en;q=0.9",
                }
                tls_sess = await self._ensure_tls_session()
                for gateway_base in gateway_bases:
                    gateway_base = self._normalise_gateway_base(gateway_base)
                    gateway_url = f"{gateway_base.rstrip('/')}/?v=9&encoding=json"
                    if tls_sess is not None and hasattr(tls_sess, "ws_connect"):
                        try:
                            raw_ws = await asyncio.wait_for(
                                tls_sess.ws_connect(gateway_url, headers=ws_headers),
                                timeout=20,
                            )
                            self.ws = _CurlWSAdapter(raw_ws)
                            break
                        except Exception as curl_ws_err:
                            connection_error = curl_ws_err
                            if "impersonat" in type(curl_ws_err).__name__.lower() or "impersonat" in str(curl_ws_err).lower():
                                runtime_state["working_tls_target"] = "chrome"
                    try:
                        self.ws = await asyncio.wait_for(
                            self.http_session.ws_connect(
                                gateway_url,
                                heartbeat=None,
                                autoclose=True,
                                autoping=True,
                                max_msg_size=0,
                                headers=ws_headers,
                            ),
                            timeout=20,
                        )
                        break
                    except Exception as error:
                        connection_error = error
                        print(
                            f"[VC Manager] {self.name} could not open {gateway_base}: "
                            f"{type(error).__name__}: {sanitize_log_text(error)}",
                            type_="ERROR",
                        )

                if self.ws is None:
                    raise connection_error or ConnectionError("Discord Gateway connection failed")

                if self._closing or runtime_state.get("closed", False):
                    try:
                        await self.ws.close(code=4000)
                    except Exception:
                        pass
                    self.ws = None
                    return False

                self._gateway_generation += 1
                gateway_generation = self._gateway_generation
                self._authenticated_generation = 0
                self._gateway_ready.clear()
                self._heartbeat_acknowledged = True
                self._last_heartbeat_sent_at = 0.0
                gateway_ws = self.ws
                self.listener_task = safe_create_task(
                    self._gateway_loop(gateway_ws, gateway_generation)
                )
                if self.listener_task is None:
                    try:
                        await gateway_ws.close(code=4000)
                    except Exception:
                        pass
                    if self.ws is gateway_ws:
                        self.ws = None
                    self._set_status("Gateway failed", "Nighty could not start the account gateway task. Restart Nighty and try again.")
                    return False
                return True
            except Exception as e:
                print(f"[VC Manager] Gateway connect failed for {self.name}: {sanitize_log_text(e)}", type_="ERROR")
                self._set_status("Gateway failed", "Could not reach Discord. Check your connection, VPN, or firewall.")
                if self.http_session and not self.http_session.closed:
                    await self.http_session.close()
                self.http_session = None
                self.ws = None
                if self._can_auto_reconnect():
                    self._schedule_reconnect(10)
                return False
            finally:
                self._starting = False

        async def _heartbeat(self, gateway_ws, gateway_generation, interval):
            try:
                interval_seconds = max(float(interval) / 1000.0, 1.0)
                self._heartbeat_interval_s = interval_seconds
                await asyncio.sleep(random.random() * interval_seconds)
                while (
                    self.ws is gateway_ws
                    and self._gateway_generation == gateway_generation
                    and not gateway_ws.closed
                    and not self._closing
                    and not runtime_state.get("closed", False)
                ):
                    if not self._heartbeat_acknowledged:
                        self._retry_delay = 2
                        if self._can_auto_reconnect():
                            self._set_status(
                                "Reconnecting",
                                "Heartbeat ACK timed out. Opening a fresh gateway session.",
                            )
                        else:
                            self._set_status(
                                "Heartbeat failed",
                                "Heartbeat ACK timed out. Enable Alt Auto-Reconnect to recover on its own.",
                            )
                        await gateway_ws.close(code=4000, message=b"Heartbeat ACK timeout")
                        return
                    self._heartbeat_acknowledged = False
                    self._last_heartbeat_sent_at = time.monotonic()
                    await asyncio.wait_for(
                        gateway_ws.send_json({"op": 1, "d": self.sequence}),
                        timeout=10,
                    )
                    await asyncio.sleep(interval_seconds)
            except asyncio.CancelledError:
                pass
            except Exception as error:
                if not self._closing and not runtime_state.get("closed", False):
                    print(f"[VC Manager] Heartbeat stopped for {self.name}: {sanitize_log_text(error)}", type_="ERROR")
                    if (
                        self.ws is gateway_ws
                        and self._gateway_generation == gateway_generation
                        and not gateway_ws.closed
                    ):
                        try:
                            await gateway_ws.close(code=4000, message=b"Heartbeat send failed")
                        except Exception as close_error:
                            print(
                                f"[VC Manager] Could not restart {self.name} after a heartbeat failure: {sanitize_log_text(close_error)}",
                                type_="ERROR",
                            )

        async def _gateway_loop(self, gateway_ws, gateway_generation):
            should_reconnect = True
            close_handled = False
            gateway_heartbeat_task = None
            try:
                async for msg in gateway_ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(msg.data)
                        if data.get("s") is not None:
                            self.sequence = data["s"]
                        op = data.get("op")
                        t = data.get("t")
                        d = data.get("d")

                        if op == 10:
                            interval = d["heartbeat_interval"]
                            self._heartbeat_acknowledged = True
                            if gateway_heartbeat_task and not gateway_heartbeat_task.done():
                                gateway_heartbeat_task.cancel()
                            gateway_heartbeat_task = safe_create_task(
                                self._heartbeat(gateway_ws, gateway_generation, interval)
                            )
                            self.heartbeat_task = gateway_heartbeat_task
                            await self._send_gateway_login(gateway_ws)
                        elif op == 1:
                            self._last_heartbeat_sent_at = time.monotonic()
                            await asyncio.wait_for(
                                gateway_ws.send_json({"op": 1, "d": self.sequence}),
                                timeout=10,
                            )
                        elif op == 11:
                            self._heartbeat_acknowledged = True
                            now_mono = time.monotonic()
                            self._last_heartbeat_ack_at = now_mono
                            if self._ready_at > 0 and (now_mono - self._ready_at) >= 60.0:
                                self._reconnect_attempts = 0
                            if self._last_heartbeat_sent_at > 0:
                                self.latency_ms = max(0, int(round((now_mono - self._last_heartbeat_sent_at) * 1000)))
                        elif t == "READY":
                            self._clear_watched_stream()
                            self._channel_streamers.clear()
                            self._streamer_channel.clear()
                            self.session_id = d.get("session_id")
                            resume_url = str(d.get("resume_gateway_url") or "").strip()
                            if resume_url:
                                self.resume_gateway_url = resume_url
                            user = d.get("user") or {}
                            self.user_id = str(user.get("id")) if user.get("id") else None
                            self.username = str(user.get("global_name") or user.get("username") or "").strip()
                            avatar_hash = str(user.get("avatar") or "")
                            if self.user_id and avatar_hash:
                                extension = "gif" if avatar_hash.startswith("a_") else "png"
                                self.avatar_url = (
                                    f"https://cdn.discordapp.com/avatars/{self.user_id}/"
                                    f"{avatar_hash}.{extension}?size=64"
                                )
                            elif self.user_id:
                                avatar_index = (int(self.user_id) >> 22) % 6
                                self.avatar_url = f"https://cdn.discordapp.com/embed/avatars/{avatar_index}.png"
                            for guild_obj in d.get("guilds") or []:
                                self._ingest_guild_payload(guild_obj)
                            try:
                                refresh_destination_account_items(preserve_selection=True)
                            except (NameError, RuntimeError):
                                pass
                            self._ready_at = time.monotonic()
                            self._unauth_drops = 0
                            self._authenticated_generation = gateway_generation
                            self._gateway_ready.set()
                            if not self.is_in_vc and self.desired_guild_id and self.desired_channel_id:
                                self._sync_voice_from_primary_cache(self.desired_guild_id, self.desired_channel_id)
                            self._set_status("Connected" if self.is_in_vc else "Ready")
                            if self.desired_channel_id:
                                if not self.is_in_vc or self.current_channel_id != self.desired_channel_id:
                                    # Wait briefly for READY_SUPPLEMENTAL before sending op 4
                                    self._schedule_voice_restore(1.5)
                                elif self.desired_streaming and not self.is_streaming:
                                    self._schedule_stream_start()
                        elif t == "READY_SUPPLEMENTAL" and isinstance(d, dict):
                            for guild_sup in d.get("guilds") or []:
                                if not isinstance(guild_sup, dict):
                                    continue
                                sup_gid = str(guild_sup.get("id") or "")
                                for vs in guild_sup.get("voice_states") or []:
                                    if not isinstance(vs, dict):
                                        continue
                                    vs_uid = str(vs.get("user_id") or "")
                                    sup_cid = vs.get("channel_id")
                                    if sup_cid and vs_uid and vs.get("self_stream"):
                                        sup_cid_s = str(sup_cid)
                                        self._channel_streamers.setdefault(sup_cid_s, set()).add(vs_uid)
                                        self._streamer_channel[vs_uid] = sup_cid_s
                                    if not self.user_id or vs_uid != self.user_id:
                                        continue
                                    if sup_cid:
                                        eff_gid = str(vs.get("guild_id") or sup_gid or self.desired_guild_id or "")
                                        self.is_in_vc = True
                                        self.current_guild_id = eff_gid or None
                                        self.current_channel_id = str(sup_cid)
                                        self.is_muted = bool(vs.get("self_mute", self.is_muted))
                                        self.is_deafened = bool(vs.get("self_deaf", self.is_deafened))
                                        self.is_streaming = bool(vs.get("self_stream", False))
                                        self.is_camera_on = bool(vs.get("self_video", self.is_camera_on))
                                        self._begin_voice_session(eff_gid, str(sup_cid))
                                        if self.desired_channel_id and str(sup_cid) == str(self.desired_channel_id):
                                            if self._restore_task and not self._restore_task.done():
                                                self._restore_task.cancel()
                                            self._restore_task = None
                                            if self.desired_streaming and not self.is_streaming:
                                                self._schedule_stream_start()
                                        self._set_status("Connected")
                            if self.is_in_vc:
                                self._maybe_auto_view_stream()
                        elif t == "GUILD_CREATE":
                            self._ingest_guild_payload(d)
                        elif t == "GUILD_DELETE" and isinstance(d, dict) and d.get("id"):
                            removed_gid = str(d["id"])
                            if not d.get("unavailable"):
                                self.guild_cache = [g for g in self.guild_cache if g.get("id") != removed_gid]
                                for removed_ch in self.channel_cache.pop(removed_gid, []) or []:
                                    rcid = str(removed_ch.get("id") or "")
                                    if rcid:
                                        for stale_uid in self._channel_streamers.pop(rcid, ()):
                                            if self._streamer_channel.get(stale_uid) == rcid:
                                                self._streamer_channel.pop(stale_uid, None)
                        elif t in ("CHANNEL_CREATE", "CHANNEL_UPDATE") and isinstance(d, dict) and d.get("guild_id"):
                            gid_str = str(d["guild_id"])
                            if int(d.get("type", -1)) in (2, 13):
                                ch_list = [c for c in self.channel_cache.get(gid_str, []) if c.get("id") != str(d.get("id"))]
                                ch_list.append({
                                    "id": str(d.get("id")),
                                    "name": str(d.get("name") or "Voice channel"),
                                    "position": int(d.get("position", 0) or 0),
                                    "user_limit": int(d.get("user_limit", 0) or 0),
                                })
                                ch_list.sort(key=lambda item: (item["position"], item["name"].casefold()))
                                self.channel_cache[gid_str] = ch_list
                        elif t == "CHANNEL_DELETE" and isinstance(d, dict) and d.get("guild_id"):
                            gid_str = str(d["guild_id"])
                            del_cid = str(d.get("id") or "")
                            if del_cid:
                                for stale_uid in self._channel_streamers.pop(del_cid, ()):
                                    if self._streamer_channel.get(stale_uid) == del_cid:
                                        self._streamer_channel.pop(stale_uid, None)
                            if gid_str in self.channel_cache:
                                self.channel_cache[gid_str] = [
                                    c for c in self.channel_cache[gid_str] if c.get("id") != del_cid
                                ]
                        elif t == "RESUMED":
                            self._ready_at = time.monotonic()
                            self._unauth_drops = 0
                            self._authenticated_generation = gateway_generation
                            self._gateway_ready.set()
                            resumed_vs = getattr(self, "_resumable_voice_state", None)
                            self._resumable_voice_state = None
                            if (
                                resumed_vs
                                and self.desired_channel_id
                                and str(resumed_vs[1]) == str(self.desired_channel_id)
                            ):
                                self.is_in_vc = True
                                self.current_guild_id = resumed_vs[0]
                                self.current_channel_id = resumed_vs[1]
                                self.is_muted = bool(resumed_vs[2])
                                self.is_deafened = bool(resumed_vs[3])
                                self.is_streaming = bool(resumed_vs[4])
                                self.is_camera_on = bool(resumed_vs[5])
                                self._set_status("Connected")
                                if self.desired_streaming and not self.is_streaming:
                                    self._schedule_stream_start()
                            elif self.desired_channel_id:
                                self._set_status("Voice reconnecting")
                                self._schedule_voice_restore(1.0)
                            else:
                                self._set_status("Ready")
                        elif t == "STREAM_DELETE" and isinstance(d, dict):
                            del_key = str(d.get("stream_key") or "")
                            if del_key and del_key == self.watching_stream_key:
                                self._clear_watched_stream()
                                self._refresh_row()
                        elif t == "VOICE_STATE_UPDATE" and isinstance(d, dict):
                            vs_uid = str(d.get("user_id") or "")
                            vs_cid_raw = d.get("channel_id")
                            vs_cid_str = str(vs_cid_raw) if vs_cid_raw else None
                            if vs_uid:
                                cur_cid_str = str(self.current_channel_id or "")
                                cur_ch_changed = False
                                prev_s_cid = self._streamer_channel.get(vs_uid)
                                is_now_streaming = bool(vs_cid_str and d.get("self_stream", False))
                                if prev_s_cid and (not is_now_streaming or prev_s_cid != vs_cid_str):
                                    s_set = self._channel_streamers.get(prev_s_cid)
                                    if s_set:
                                        s_set.discard(vs_uid)
                                        if not s_set:
                                            self._channel_streamers.pop(prev_s_cid, None)
                                    self._streamer_channel.pop(vs_uid, None)
                                    if self.is_in_vc and prev_s_cid == cur_cid_str:
                                        cur_ch_changed = True
                                if is_now_streaming:
                                    s_set = self._channel_streamers.setdefault(vs_cid_str, set())
                                    if vs_uid not in s_set:
                                        s_set.add(vs_uid)
                                        if self.is_in_vc and vs_cid_str == cur_cid_str:
                                            cur_ch_changed = True
                                    self._streamer_channel[vs_uid] = vs_cid_str
                                    if self.is_in_vc and vs_cid_str == cur_cid_str:
                                        self._maybe_auto_view_stream(preferred_streamer_id=vs_uid)
                                if (
                                    self.watching_streamer_id
                                    and vs_uid == self.watching_streamer_id
                                    and (
                                        not vs_cid_str
                                        or vs_cid_str != cur_cid_str
                                        or not d.get("self_stream", False)
                                    )
                                ):
                                    self._clear_watched_stream()
                                    cur_ch_changed = True
                                if cur_ch_changed:
                                    self._refresh_row()
                            if self.user_id and vs_uid == self.user_id:
                                was_in_vc = self.is_in_vc
                                previous_guild_id = self.current_guild_id
                                previous_channel_id = self.current_channel_id
                                channel_id = d.get("channel_id")
                                guild_id = d.get("guild_id")
                                guild_id_str = str(guild_id) if guild_id else None
                                if not channel_id:
                                    # Ignore stale leave events from an old guild when moving cross-guild.
                                    if guild_id_str and (
                                        (self.is_in_vc and self.current_guild_id and guild_id_str != str(self.current_guild_id))
                                        or (self.desired_guild_id and guild_id_str != str(self.desired_guild_id))
                                    ):
                                        continue
                                    self.is_in_vc = False
                                    self.current_channel_id = None
                                    self.current_guild_id = None
                                    if was_in_vc or self.voice_session_started_at:
                                        self._finish_voice_session(
                                            "Disconnected" if self.desired_channel_id else "Left"
                                        )
                                    self.is_muted = False
                                    self.is_deafened = False
                                    self.is_streaming = False
                                    self.is_camera_on = False
                                    self._clear_watched_stream()
                                    if self.desired_channel_id and self._can_auto_reconnect():
                                        self._unexpected_voice_losses += 1
                                        delay = min(pacing_reconnect_base * (2 ** min(self._unexpected_voice_losses - 1, 4)), 120)
                                        self._set_status(
                                            "Voice disconnected",
                                            f"Removed from voice. Retrying in {delay}s unless you press Leave.",
                                        )
                                        if self._restore_task and not self._restore_task.done():
                                            self._restore_task.cancel()
                                        self._restore_task = None
                                        self._schedule_voice_restore(delay)
                                    elif self.desired_channel_id and not self._closing:
                                        self.clear_desired_voice()
                                        self._set_status(
                                            "Voice disconnected",
                                            "Removed from voice. Alt Auto-Reconnect is disabled.",
                                        )
                                    else:
                                        self._set_status("Ready")
                                else:
                                    self.is_in_vc = True
                                    self.current_channel_id = str(channel_id)
                                    self.current_guild_id = guild_id_str
                                    if (
                                        self.desired_channel_id
                                        and str(channel_id) != str(self.desired_channel_id)
                                        and not self._closing
                                    ):
                                        if self._effective_lock_channel():
                                            now_m = time.monotonic()
                                            wait_s = max(0.6, pacing_anti_move - (now_m - self._last_anti_move_at))
                                            self._last_anti_move_at = now_m
                                            self._schedule_voice_restore(wait_s, force=True)
                                        else:
                                            self.desired_guild_id = guild_id_str or self.desired_guild_id
                                            self.desired_channel_id = str(channel_id)
                                    if (
                                        was_in_vc
                                        and previous_channel_id
                                        and str(previous_channel_id) != str(channel_id)
                                    ):
                                        self._finish_voice_session("Moved")
                                        self._clear_watched_stream()
                                    self._begin_voice_session(guild_id or previous_guild_id, channel_id)
                                    self._unexpected_voice_losses = 0
                                    self.is_muted = bool(d.get("self_mute", self.is_muted))
                                    self.is_deafened = bool(d.get("self_deaf", self.is_deafened))
                                    self.is_streaming = bool(d.get("self_stream", False))
                                    self.is_camera_on = bool(d.get("self_video", self.is_camera_on))
                                    self._set_status("Connected")
                                    if self.desired_streaming and not self.is_streaming and (not was_in_vc or previous_channel_id != str(channel_id)):
                                        self._schedule_stream_start()
                                    if not was_in_vc or str(previous_channel_id or "") != str(channel_id):
                                        self._maybe_auto_view_stream()
                        elif op == 7:
                            # Use close code 4000 (not 1000) so Discord keeps the session resumable.
                            close_handled = True
                            self._retry_delay = 1
                            self._set_status("Reconnecting")
                            await gateway_ws.close(code=4000, message=b"Gateway requested reconnect")
                        elif op == 9:
                            close_handled = True
                            can_resume = bool(d)
                            if not can_resume:
                                self._clear_gateway_session()
                            self._retry_delay = random.uniform(1.5, 5.0)
                            self._set_status("Reconnecting")
                            await gateway_ws.close(code=4000, message=b"Invalid session")
                    elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSE):
                        close_handled = True
                        close_code = getattr(gateway_ws, "close_code", None)
                        status, message, should_reconnect, retry_delay = self._gateway_close_details(close_code)
                        if self._normalise_close_code(close_code) in (4001, 4002, 4003, 4005, 4007, 4009):
                            self._clear_gateway_session()
                        if not should_reconnect:
                            self._terminal_failure = True
                        self._retry_delay = retry_delay
                        if close_code or not self._closing:
                            self._set_status(status, message)
                        break
                    elif msg.type == aiohttp.WSMsgType.ERROR:
                        close_handled = True
                        close_code = getattr(gateway_ws, "close_code", None)
                        close_code_value = self._normalise_close_code(close_code)
                        exception = gateway_ws.exception()
                        status, message, should_reconnect, retry_delay = self._gateway_close_details(close_code)
                        if close_code_value in (4001, 4002, 4003, 4005, 4007, 4009):
                            self._clear_gateway_session()
                        if not should_reconnect:
                            self._terminal_failure = True
                        self._retry_delay = retry_delay
                        if exception:
                            exception_text = sanitize_log_text(exception).strip() or "no additional details"
                            code_text = close_code_value if close_code_value is not None else "unknown"
                            transport_error = (
                                f"{type(exception).__name__}: {exception_text} "
                                f"(close code {code_text})"
                            )
                            if transport_error != self._last_transport_error:
                                print(
                                    f"[VC Manager] {self.name} gateway transport error: {transport_error}",
                                    type_="ERROR"
                                )
                                self._last_transport_error = transport_error
                        self._set_status(status, message)
                        break
                # aiohttp's `async for` stops on CLOSE/CLOSED before yielding them,
                # so inspect gateway_ws.close_code here when the loop ends naturally.
                if (
                    not close_handled
                    and self.ws is gateway_ws
                    and self._gateway_generation == gateway_generation
                ):
                    close_code = getattr(gateway_ws, "close_code", None)
                    if close_code is not None or not self._closing:
                        status, message, should_reconnect, retry_delay = self._gateway_close_details(close_code)
                        if self._normalise_close_code(close_code) in (4001, 4002, 4003, 4005, 4007, 4009):
                            self._clear_gateway_session()
                        if not should_reconnect:
                            self._terminal_failure = True
                        self._retry_delay = retry_delay
                        if close_code or not self._closing:
                            self._set_status(status, message)
            except asyncio.CancelledError:
                should_reconnect = False
                raise
            except Exception as e:
                print(f"[VC Manager] Gateway loop terminated for {self.name}: {sanitize_log_text(e)}", type_="ERROR")
                if not self.last_error:
                    self._set_status("Gateway failed", "The account lost its Discord connection. VC Manager will retry it.")
            finally:
                if not gateway_ws.closed:
                    try:
                        await gateway_ws.close(code=4000 if should_reconnect else 1000)
                    except Exception as error:
                        print(f"[VC Manager] Could not close gateway for {self.name}: {sanitize_log_text(error)}", type_="ERROR")
                is_current_generation = (
                    self.ws is gateway_ws and self._gateway_generation == gateway_generation
                )
                if is_current_generation:
                    if self.is_in_vc and self.session_id and should_reconnect and not self._closing:
                        self._resumable_voice_state = (
                            self.current_guild_id,
                            self.current_channel_id,
                            self.is_muted,
                            self.is_deafened,
                            self.is_streaming,
                            self.is_camera_on,
                        )
                    else:
                        self._resumable_voice_state = None
                    self._gateway_ready.clear()
                    self.ws = None
                    self.is_in_vc = False
                    self.current_channel_id = None
                    self.current_guild_id = None
                    self._clear_watched_stream()
                if gateway_heartbeat_task and not gateway_heartbeat_task.done():
                    gateway_heartbeat_task.cancel()
                if self.heartbeat_task is gateway_heartbeat_task:
                    self.heartbeat_task = None
                if is_current_generation:
                    if self._restore_task and not self._restore_task.done():
                        self._restore_task.cancel()
                    self._restore_task = None
                self._refresh_row()
                if is_current_generation and self._can_auto_reconnect() and should_reconnect:
                    was_authed = (self._authenticated_generation == gateway_generation)
                    if not was_authed:
                        self._unauth_drops += 1
                        if self._unauth_drops >= 4:
                            self._retry_delay = None
                            self._set_status(
                                "Sign-in paused",
                                "Gateway dropped before sign-in finished. Check this account, then click Reconnect Gateway.",
                            )
                        else:
                            delay = min(15.0 * (2 ** (self._unauth_drops - 1)), 120.0) + random.uniform(1.0, 4.0)
                            self._retry_delay = None
                            self._schedule_reconnect(delay)
                    else:
                        self._reconnect_attempts += 1
                        exp_delay = min(pacing_reconnect_base * (2 ** min(self._reconnect_attempts - 1, 5)), 180.0)
                        delay = max(float(self._retry_delay or 0.0), exp_delay)
                        delay += random.uniform(0.0, min(4.0, delay * 0.15))
                        self._retry_delay = None
                        self._schedule_reconnect(delay)
                elif is_current_generation and not self._closing and should_reconnect and not self._effective_auto_reconnect():
                    self._retry_delay = None
                    self._set_status("Disconnected", "Gateway closed. Auto-Reconnect is off for this account.")

        async def join_vc(self, guild_id, channel_id, mute=False, deaf=False, stream=False, video=False):
            if not await self.start_gateway():
                return False
            expected_generation = self._gateway_generation
            expected_ws = self.ws
            try:
                await asyncio.wait_for(self._gateway_ready.wait(), timeout=20)
            except asyncio.TimeoutError:
                if self._gateway_generation != expected_generation or self.ws is not expected_ws:
                    self._set_status(
                        "Gateway reconnecting",
                        "Discord replaced the connection while this account was signing in. Try Join again in a moment.",
                    )
                    return False
                self._set_status(
                    "Gateway login timed out",
                    "Discord opened the connection but did not finish signing in. VC Manager will reconnect and try again.",
                )
                if expected_ws and not expected_ws.closed:
                    await expected_ws.close(code=4000, message=b"Gateway login timeout")
                self._schedule_reconnect(5)
                return False
            if (
                self._authenticated_generation != expected_generation
                or self._gateway_generation != expected_generation
                or not self.ws
                or self.ws.closed
            ):
                self._set_status("Gateway reconnecting", "Wait for this account to finish reconnecting, then try Join again.")
                return False

            if not self.ws or self.ws.closed or not self.user_id:
                if not self.last_error:
                    self._set_status(
                        "Signing in" if self._gateway_transport_alive() else "Login failed",
                        "Discord has not confirmed this account yet. Try Join again in a moment."
                        if self._gateway_transport_alive() else
                        "The account gateway closed before Discord confirmed the login. Check the account in Discord.",
                    )
                return False

            if not any(
                str(guild.get("id") or "") == str(guild_id)
                for guild in self.guild_cache
            ):
                await self.fetch_guilds(force=False)

            if not self.is_in_vc or self.current_channel_id != str(channel_id):
                self._sync_voice_from_primary_cache(guild_id, channel_id)
            if self.is_in_vc and self.current_channel_id == str(channel_id):
                self.set_desired_voice(guild_id, channel_id, mute, deaf, stream, video)
                controls_differ = (
                    bool(mute) != self.is_muted
                    or bool(deaf) != self.is_deafened
                    or bool(video) != self.is_camera_on
                    or bool(stream) != self.is_streaming
                )
                if controls_differ:
                    await self.set_voice_controls(
                        mute=bool(mute),
                        deaf=bool(deaf),
                        stream=bool(stream),
                        video=bool(video),
                    )
                elif self.desired_streaming and not self.is_streaming:
                    self._schedule_stream_start()
                self._begin_voice_session(guild_id, channel_id)
                self._set_status("Connected")
                state_saved = update_saved_token(
                    self.record_id,
                    preferred_guild_id=str(guild_id),
                    preferred_channel_id=str(channel_id),
                    stay_connected=True,
                    muted=self.is_muted,
                    deafened=self.is_deafened,
                    streaming=self.desired_streaming,
                    camera_on=self.is_camera_on,
                )
                if not state_saved:
                    self.last_error = (
                        "Connected, but Nighty could not save this destination. "
                        "Keep Nighty open and check the scripts JSON folder permissions."
                    )
                return True

            access_error = await self._channel_access_error(channel_id)
            if access_error:
                self._set_status("Join blocked", access_error)
                return False

            if self.watching_stream_key:
                await self.stop_watching_stream(send_packet=bool(self.ws and not self.ws.closed))
            self.is_muted = bool(mute)
            self.is_deafened = bool(deaf)
            self.is_streaming = False
            self.is_camera_on = bool(video)
            self.set_desired_voice(guild_id, channel_id, mute, deaf, stream, video)
            self._set_status("Joining")

            payload = {
                "op": 4,
                "d": {
                    "guild_id": str(guild_id),
                    "channel_id": str(channel_id) if channel_id else None,
                    "self_mute": self.is_muted,
                    "self_deaf": self.is_deafened,
                    "self_video": self.is_camera_on
                }
            }
            try:
                await self.ws.send_json(payload)
            except Exception as e:
                print(f"[VC Manager] Voice join packet failed for {self.name}: {sanitize_log_text(e)}", type_="ERROR")
                self._set_status("Join failed", "Could not send the voice join request. Reconnect the account and try again.")
                return False

            # Discord may delay VOICE_STATE_UPDATE when several tokens connect.
            for _ in range(150):
                if self.desired_channel_id != str(channel_id):
                    return False
                if not self.is_in_vc or self.current_channel_id != str(channel_id):
                    self._sync_voice_from_primary_cache(guild_id, channel_id)
                if self.is_in_vc and self.current_channel_id == str(channel_id):
                    if self.desired_streaming and not self.is_streaming:
                        self._schedule_stream_start()
                    self._set_status("Connected")
                    state_saved = update_saved_token(
                        self.record_id,
                        preferred_guild_id=str(guild_id),
                        preferred_channel_id=str(channel_id),
                        stay_connected=True,
                        muted=self.is_muted,
                        deafened=self.is_deafened,
                        streaming=self.desired_streaming,
                        camera_on=self.is_camera_on,
                    )
                    if not state_saved:
                        self.last_error = (
                            "Connected, but Nighty could not save this destination. "
                            "Keep Nighty open and check the scripts JSON folder permissions."
                        )
                    return True
                if not self.ws or self.ws.closed:
                    break
                await asyncio.sleep(0.2)

            if self.desired_channel_id != str(channel_id):
                return False
            access_error = await self._channel_access_error(channel_id)
            if access_error:
                if self._terminal_failure or access_error.startswith((
                    "This account cannot access", "This account is not allowed",
                    "Discord requires email", "Discord rejected this token",
                )):
                    self.clear_desired_voice()
                    self._set_status("Join blocked", access_error)
                    return False
                self._set_status("Join pending", f"{access_error} VC Manager will retry unless you press Leave.")
                self._schedule_voice_restore(5)
                return False
            # A delayed voice event is not a rejection. Keep the requested
            # destination so the watchdog can finish the join after this call.
            saved = update_saved_token(
                self.record_id,
                preferred_guild_id=str(guild_id),
                preferred_channel_id=str(channel_id),
                stay_connected=True,
                muted=self.desired_muted,
                deafened=self.desired_deafened,
                streaming=self.desired_streaming,
                camera_on=self.desired_camera,
            )
            self._set_status(
                "Join pending",
                "Discord has not confirmed the voice join yet. VC Manager will keep trying unless you press Leave."
                if saved else
                "Discord has not confirmed the voice join yet. VC Manager will retry while Nighty stays open, but could not save this destination for a restart.",
            )
            self._schedule_voice_restore(5)
            return False

        async def set_voice_controls(self, mute=None, deaf=None, stream=None, video=None):
            """Update this managed account without changing its voice channel."""
            if (
                not self.is_in_vc
                or not self.current_guild_id
                or not self.current_channel_id
                or not self.ws
                or self.ws.closed
            ):
                self._set_status("Not connected", "Connect this account before changing its voice controls.")
                return False

            requested_changes = (
                mute is not None and as_bool(mute) != self.is_muted,
                deaf is not None and as_bool(deaf) != self.is_deafened,
                stream is not None,
                video is not None and as_bool(video) != self.is_camera_on,
            )
            if not any(requested_changes):
                return True

            old_state = (
                self.is_muted,
                self.is_deafened,
                self.is_streaming,
                self.is_camera_on,
            )
            old_desired_state = (
                self.desired_muted,
                self.desired_deafened,
                self.desired_streaming,
                self.desired_camera,
            )
            if mute is not None:
                self.is_muted = as_bool(mute)
                self.desired_muted = self.is_muted
            if deaf is not None:
                self.is_deafened = as_bool(deaf)
                self.desired_deafened = self.is_deafened
            if stream is not None:
                self.desired_streaming = as_bool(stream)
            if video is not None:
                self.is_camera_on = as_bool(video)
                self.desired_camera = self.is_camera_on

            try:
                if mute is not None or deaf is not None or video is not None:
                    await self.ws.send_json({
                        "op": 4,
                        "d": {
                            "guild_id": str(self.current_guild_id),
                            "channel_id": str(self.current_channel_id),
                            "self_mute": self.is_muted,
                            "self_deaf": self.is_deafened,
                            "self_video": self.is_camera_on,
                        }
                    })

                if stream is not None:
                    if self.desired_streaming:
                        stream_payload = {
                            "op": 18,
                            "d": {
                                "type": "guild",
                                "guild_id": str(self.current_guild_id),
                                "channel_id": str(self.current_channel_id),
                                "preferred_region": None,
                            }
                        }
                    else:
                        if not self.user_id:
                            stream_payload = None
                        else:
                            stream_payload = {
                                "op": 19,
                                "d": {
                                    "stream_key": (
                                        f"guild:{self.current_guild_id}:"
                                        f"{self.current_channel_id}:{self.user_id}"
                                    )
                                }
                            }
                    if stream_payload is not None:
                        await self.ws.send_json(stream_payload)
            except Exception as e:
                (
                    self.is_muted,
                    self.is_deafened,
                    self.is_streaming,
                    self.is_camera_on,
                ) = old_state
                (
                    self.desired_muted,
                    self.desired_deafened,
                    self.desired_streaming,
                    self.desired_camera,
                ) = old_desired_state
                print(f"[VC Manager] Voice control update failed for {self.name}: {sanitize_log_text(e)}", type_="ERROR")
                self._set_status("Control failed", "Discord rejected this account's voice control update.")
                return False

            self._set_status("Connected")
            saved = update_saved_token(
                self.record_id,
                muted=self.is_muted,
                deafened=self.is_deafened,
                streaming=self.desired_streaming,
                camera_on=self.is_camera_on,
            )
            if not saved:
                self._set_status(
                    "Connected",
                    "Discord applied the control, but Nighty could not save it for the next restart. Check the scripts JSON folder permissions.",
                )
            return True

        def _maybe_auto_view_stream(self, preferred_streamer_id=None):
            if (
                not is_auto_view_stream
                or self._closing
                or not self.is_in_vc
                or not self.current_channel_id
                or not self.ws
                or self.ws.closed
            ):
                return
            cid_s = str(self.current_channel_id)
            self_uid = str(self.user_id or "")
            want_uid = str(auto_view_target_id or "").strip()
            candidates = []
            if preferred_streamer_id:
                p_s = str(preferred_streamer_id).strip()
                if is_valid_snowflake(p_s) and p_s != self_uid:
                    candidates.append(p_s)
            for s_uid in self._channel_streamers.get(cid_s, ()):
                if is_valid_snowflake(s_uid) and s_uid != self_uid and s_uid not in candidates:
                    candidates.append(s_uid)
            if cid_s.isascii() and cid_s.isdigit():
                ch_obj = bot.get_channel(int(cid_s))
                if ch_obj:
                    entries, _ = get_channel_participant_entries(ch_obj)
                    for e in entries:
                        eid = str(e.get("id") or "")
                        if is_valid_snowflake(eid) and eid != self_uid and "Stream" in (e.get("flags") or []) and eid not in candidates:
                            candidates.append(eid)
            chosen = None
            if want_uid:
                if want_uid in candidates:
                    chosen = want_uid
            else:
                if self.watching_streamer_id and str(self.watching_streamer_id) in candidates:
                    return
                if candidates:
                    chosen = candidates[0]
            if not chosen or str(self.watching_streamer_id or "") == chosen:
                return
            now_m = time.monotonic()
            if (now_m - float(getattr(self, "_last_auto_view_at", 0.0))) < 2.5:
                return
            self._last_auto_view_at = now_m
            sname = ""
            if cid_s.isascii() and cid_s.isdigit():
                ch_obj = bot.get_channel(int(cid_s))
                g_obj = getattr(ch_obj, "guild", None) if ch_obj else None
                m_obj = g_obj.get_member(int(chosen)) if g_obj else None
                if m_obj:
                    sname = str(getattr(m_obj, "display_name", getattr(m_obj, "name", "")))
            if not sname and hasattr(bot, "get_user"):
                u_obj = bot.get_user(int(chosen))
                if u_obj:
                    sname = str(getattr(u_obj, "display_name", getattr(u_obj, "name", "")))
            safe_create_task(self.watch_stream(chosen, sname))

        def _clear_watched_stream(self):
            if self._stream_ping_task and not self._stream_ping_task.done():
                self._stream_ping_task.cancel()
            self._stream_ping_task = None
            self.watching_stream_key = None
            self.watching_streamer_id = None
            self.watching_streamer_name = ""

        def _start_stream_ping(self, stream_key):
            if self._stream_ping_task and not self._stream_ping_task.done():
                self._stream_ping_task.cancel()

            async def ping_loop():
                try:
                    while (
                        not self._closing
                        and not runtime_state.get("closed", False)
                        and self.watching_stream_key == stream_key
                        and self.is_in_vc
                        and self.ws
                        and not self.ws.closed
                    ):
                        await asyncio.sleep(30)
                        if (
                            self._closing
                            or runtime_state.get("closed", False)
                            or self.watching_stream_key != stream_key
                            or not self.is_in_vc
                            or not self.ws
                            or self.ws.closed
                        ):
                            return
                        await self.ws.send_json({
                            "op": 21,
                            "d": {"stream_key": stream_key},
                        })
                except asyncio.CancelledError:
                    return
                except Exception:
                    return

            self._stream_ping_task = safe_create_task(ping_loop())

        async def _stop_watching_stream_unlocked(self, send_packet=True):
            old_key = self.watching_stream_key
            self._clear_watched_stream()
            if send_packet and old_key and self.ws and not self.ws.closed:
                try:
                    await self.ws.send_json({
                        "op": 19,
                        "d": {"stream_key": old_key},
                    })
                except Exception as e:
                    print(f"[VC Manager] Stream unwatch failed for {self.name}: {sanitize_log_text(e)}", type_="ERROR")
            if old_key:
                self._refresh_row()
            return bool(old_key)

        async def watch_stream(self, streamer_id, streamer_name=""):
            sid = str(streamer_id or "").strip()
            if not is_valid_snowflake(sid):
                return False
            async with self._stream_lock:
                if (
                    not self.is_in_vc
                    or not is_valid_snowflake(self.current_guild_id)
                    or not is_valid_snowflake(self.current_channel_id)
                    or not self.ws
                    or self.ws.closed
                ):
                    return False
                if self.user_id and sid == str(self.user_id):
                    return False
                stream_key = f"guild:{self.current_guild_id}:{self.current_channel_id}:{sid}"
                if self.watching_stream_key == stream_key:
                    return True
                if self.watching_stream_key:
                    await self._stop_watching_stream_unlocked(send_packet=True)
                # Re-validate after awaiting unwatch in case gateway closed or channel changed.
                if (
                    not self.is_in_vc
                    or not is_valid_snowflake(self.current_guild_id)
                    or not is_valid_snowflake(self.current_channel_id)
                    or not self.ws
                    or self.ws.closed
                ):
                    return False
                stream_key = f"guild:{self.current_guild_id}:{self.current_channel_id}:{sid}"
                try:
                    await self.ws.send_json({
                        "op": 20,
                        "d": {"stream_key": stream_key},
                    })
                except Exception as e:
                    print(f"[VC Manager] Stream watch failed for {self.name}: {sanitize_log_text(e)}", type_="ERROR")
                    return False
                clean_name = re.sub(r"[\r\n`*_~|<>]+", " ", str(streamer_name or "")).strip()[:80]
                self.watching_stream_key = stream_key
                self.watching_streamer_id = sid
                self.watching_streamer_name = clean_name
                self._start_stream_ping(stream_key)
                self._refresh_row()
                return True

        async def stop_watching_stream(self, send_packet=True):
            async with self._stream_lock:
                return await self._stop_watching_stream_unlocked(send_packet=send_packet)

        async def leave_vc(self):
            was_pending = bool(self.desired_channel_id)
            leave_guild_id = self.current_guild_id or self.desired_guild_id
            if self.watching_stream_key:
                await self.stop_watching_stream(send_packet=bool(self.ws and not self.ws.closed))
            self.clear_desired_voice()
            saved = False
            for attempt in range(3):
                saved = update_saved_token(self.record_id, stay_connected=False)
                if saved:
                    break
                if attempt < 2:
                    await asyncio.sleep(0.25)
            save_warning = ""
            if not saved:
                save_warning = (
                    "Discord received the leave request, but Nighty could not save it. "
                    "Fix the scripts JSON folder permissions before restarting Nighty, or this account may rejoin its old channel."
                )
            if not leave_guild_id or not self.ws or self.ws.closed:
                if self.is_in_vc or self.voice_session_started_at:
                    self._finish_voice_session("Left")
                self.is_in_vc = False
                self.current_channel_id = None
                self.current_guild_id = None
                self.is_muted = False
                self.is_deafened = False
                self.is_streaming = False
                self.is_camera_on = False
                self._resumable_voice_state = None
                if self.user_id or save_warning:
                    self._set_status("Ready" if self.user_id else "Disconnected", save_warning)
                return was_pending
            try:
                await self.ws.send_json({
                    "op": 4,
                    "d": {
                        "guild_id": str(leave_guild_id),
                        "channel_id": None,
                        "self_mute": False,
                        "self_deaf": False,
                        "self_video": False
                    }
                })
            except Exception as e:
                print(f"[VC Manager] Voice leave packet failed for {self.name}: {sanitize_log_text(e)}", type_="ERROR")
                self._set_status("Leave failed", "Could not send the disconnect request. Restart Nighty if the account still appears connected.")
                return False
            self._finish_voice_session("Left")
            self.is_in_vc = False
            self.current_channel_id = None
            self.current_guild_id = None
            self._set_status("Ready", save_warning)
            return True

        async def close(self, preserve_voice=False):
            self._closing = True
            if not preserve_voice and self.current_guild_id and self.ws and not self.ws.closed:
                await self.leave_vc()
            if self.heartbeat_task:
                self.heartbeat_task.cancel()
            if self.listener_task:
                self.listener_task.cancel()
            if self.reconnect_task:
                self.reconnect_task.cancel()
            if self.watchdog_task:
                self.watchdog_task.cancel()
            if self._restore_task:
                self._restore_task.cancel()
            if self._stream_start_task:
                self._stream_start_task.cancel()
            self._clear_watched_stream()
            self._channel_streamers.clear()
            self._streamer_channel.clear()
            if self.ws and not self.ws.closed:
                await self.ws.close()
            if self.http_session and not self.http_session.closed:
                await self.http_session.close()
            self.http_session = None
            if self.tls_session is not None:
                try:
                    await self.tls_session.close()
                except Exception:
                    pass
                self.tls_session = None
            self.status = "Closed"

    def init_token_clients():
        data = load_tokens()
        if data.get("_load_error"):
            print(f"[VC Manager] {data['_load_error']}", type_="ERROR")
            return
        current_ids = set()
        data_changed = False
        for idx, item in enumerate(data.get("tokens", [])):
            if not isinstance(item, dict):
                continue
            tok_id = str(item.get("id") or uuid.uuid4())
            if str(item.get("id") or "") != tok_id:
                data_changed = True
            item["id"] = tok_id
            token_str = str(item.get("token", "")).strip()
            name_str = str(item.get("label") or item.get("name") or f"Token #{idx+1}")
            current_ids.add(tok_id)

            existing = token_clients.get(tok_id)
            if existing and existing.token != token_str:
                safe_create_task(existing.close())
                del token_clients[tok_id]
                existing = None
            if not existing and token_str:
                raw_reconn = item.get("auto_reconnect_override")
                reconn_override = as_bool(raw_reconn) if raw_reconn is not None else None
                vendor_id = str(item.get("device_vendor_id") or "").strip()
                if not vendor_id:
                    vendor_id = str(uuid.uuid4())
                    item["device_vendor_id"] = vendor_id
                    data_changed = True
                launch_id = str(item.get("client_launch_id") or "").strip()
                if not launch_id:
                    launch_id = str(uuid.uuid4())
                    item["client_launch_id"] = launch_id
                    data_changed = True
                client = GatewayVoiceClient(
                    token_str,
                    name=name_str,
                    record_id=tok_id,
                    platform=item.get("platform", "web"),
                    presence_status=item.get("presence_status", "online"),
                    auto_reconnect_override=reconn_override,
                    lock_channel=as_bool(item.get("lock_channel", False)),
                    device_vendor_id=vendor_id,
                    client_launch_id=launch_id,
                )
                if item.get("user_id"):
                    client.user_id = str(item["user_id"])
                token_clients[tok_id] = client
                previous_voice = previous_token_states.get(tok_id, {})
                should_restore = as_bool(item.get("stay_connected", False)) or bool(previous_voice)
                if should_restore:
                    preferred_guild = str(previous_voice.get("guild_id") or item.get("preferred_guild_id") or "")
                    preferred_channel = str(previous_voice.get("channel_id") or item.get("preferred_channel_id") or "")
                    if preferred_guild and preferred_channel:
                        client.set_desired_voice(
                            preferred_guild,
                            preferred_channel,
                            previous_voice.get("muted", item.get("muted", False)),
                            previous_voice.get("deafened", item.get("deafened", False)),
                            previous_voice.get("streaming", item.get("streaming", False)),
                            previous_voice.get("camera_on", item.get("camera_on", False)),
                        )
                        if isinstance(previous_voice.get("session_started_at"), datetime):
                            client.voice_session_started_at = previous_voice["session_started_at"]
                            client.voice_session_guild_id = str(previous_voice.get("session_guild_id") or preferred_guild)
                            client.voice_session_channel_id = str(previous_voice.get("session_channel_id") or preferred_channel)
                        item.update({
                            "preferred_guild_id": preferred_guild,
                            "preferred_channel_id": preferred_channel,
                            "stay_connected": True,
                        })
                        data_changed = True
                safe_create_task(client.start_gateway())
            elif existing:
                existing.name = name_str
                existing.record_id = tok_id

        # Cleanup removed tokens
        for tid in list(token_clients.keys()):
            if tid not in current_ids:
                safe_create_task(token_clients[tid].close())
                del token_clients[tid]
        if data_changed and not save_tokens(data):
            print("[VC Manager] Managed account IDs could not be saved. Existing token data was not replaced.", type_="ERROR")

    # ==================== VOICE STATE HELPERS ====================

    def set_managed_target(guild_id=None, channel_id=None, channel_name=None):
        """Set or clear the voice session owned by VC Manager."""
        nonlocal managed_target
        if guild_id is None or channel_id is None:
            managed_target = None
        else:
            managed_target = {
                "guild_id": str(guild_id),
                "channel_id": str(channel_id),
                "channel_name": str(channel_name or "Voice Channel")
            }
        runtime_state["managed_target"] = managed_target

    def save_reconnect_channel(channel=None):
        target = None
        if channel is not None:
            target = {
                "guild_id": str(channel.guild.id),
                "channel_id": str(channel.id),
                "channel_name": str(channel.name),
            }

        def _apply(data):
            if data.get("reconnect_channel") == target:
                return False
            data["reconnect_channel"] = target

        update_data(_apply)

    def set_connection_start(value):
        """Keep the live session clock available across Nighty hot reloads."""
        nonlocal connection_start_time
        connection_start_time = value
        runtime_state["connection_start_time"] = value

    def get_current_voice_channel():
        """Return only the channel explicitly connected by VC Manager."""
        nonlocal active_channel
        if not managed_target:
            active_channel = None
            return None

        bot_user = getattr(bot, "user", None)
        if not bot_user:
            active_channel = None
            return None

        target_guild_id = str(managed_target.get("guild_id") or "")
        target_channel_id = str(managed_target.get("channel_id") or "")
        if not target_guild_id or not target_channel_id:
            active_channel = None
            return None

        try:
            guild = bot.get_guild(int(target_guild_id))
            if guild:
                channel = guild.get_channel(int(target_channel_id))
                voice_states = getattr(guild, "_voice_states", {})
                state = voice_states.get(bot_user.id) or voice_states.get(str(bot_user.id))
                state_channel = getattr(state, "channel", None) if state else None
                state_channel_id = getattr(state_channel, "id", None)
                if state_channel_id is None and state:
                    state_channel_id = getattr(state, "channel_id", None)

                matched_channel = channel or state_channel
                if matched_channel and str(state_channel_id or "") == target_channel_id:
                    active_channel = matched_channel
                    return matched_channel

                me = getattr(guild, "me", None) or guild.get_member(bot_user.id)
                voice_state = getattr(me, "voice", None) if me else None
                member_channel = getattr(voice_state, "channel", None) if voice_state else None
                if member_channel and str(member_channel.id) == target_channel_id:
                    active_channel = channel or member_channel
                    return active_channel
        except Exception:
            pass

        for voice_client in getattr(bot, "voice_clients", []):
            channel = getattr(voice_client, "channel", None)
            guild = getattr(channel, "guild", None) if channel else None
            if (
                channel
                and guild
                and str(guild.id) == target_guild_id
                and str(channel.id) == target_channel_id
                and getattr(voice_client, "is_connected", lambda: True)()
            ):
                active_channel = channel
                return channel

        active_channel = None
        return None

    def is_actually_connected():
        return get_current_voice_channel() is not None

    def can_set_voice_channel_status(channel):
        """Check the channel-specific Voice Channel Status permission."""
        if not channel:
            return False
        try:
            guild = getattr(channel, "guild", None)
            bot_user = getattr(bot, "user", None)
            member = None
            if guild and bot_user:
                member = getattr(guild, "me", None) or guild.get_member(bot_user.id)
            if not member or not hasattr(channel, "permissions_for"):
                return False

            permissions = channel.permissions_for(member)
            if bool(getattr(permissions, "administrator", False)):
                return True
            if bool(getattr(permissions, "set_voice_channel_status", False)):
                return True

    # Nighty builds without the named permission property can read bit 48.
            permission_value = int(getattr(permissions, "value", 0) or 0)
            return bool(permission_value & (1 << 48))
        except Exception:
            return False

    def get_primary_account_token():
        """Read Nighty's in-memory token without logging or persisting it."""
        candidates = [
            getattr(bot, "http", None),
            getattr(getattr(bot, "_connection", None), "http", None),
            bot,
        ]
        for candidate in candidates:
            if candidate is None:
                continue
            for attribute in ("token", "_token"):
                token = getattr(candidate, attribute, None)
                if token:
                    return str(token).strip()
        return ""

    async def set_voice_channel_status(channel, status):
        """Set or clear the active voice channel status through Discord REST."""
        if not channel or not can_set_voice_channel_status(channel):
            return False, "You do not have permission to change this voice channel status."

        status_value = str(status or "").strip()
        if len(status_value) > 500:
            return False, "Voice channel statuses can contain at most 500 characters."

        token = get_primary_account_token()
        if not token:
            return False, "Nighty's active Discord session token is unavailable."

        url = f"https://discord.com/api/v9/channels/{channel.id}/voice-status"
        prim_launch_id = runtime_state.setdefault("primary_client_launch_id", str(uuid.uuid4()))
        headers = build_discord_rest_headers(token, platform="web", json_body=True, client_launch_id=prim_launch_id)
        tls_sess = _new_tls_rest_session()
        try:
            status_code, _, _ = await _tls_rest_call(
                "put",
                url,
                headers=headers,
                timeout_s=15,
                json_data={"status": status_value or None},
                tls_session=tls_sess,
            )
            if status_code in (200, 204):
                return True, status_value
            if status_code == 403:
                return False, "Discord denied the Voice Channel Status permission."
            if status_code == 429:
                return False, "Discord rate-limited the status update. Try again in a moment."
            return False, f"Discord rejected the status update (HTTP {status_code})."
        except Exception as e:
            print(f"[VC Manager] Voice channel status update failed: {sanitize_log_text(e)}", type_="ERROR")
            return False, "The voice channel status request failed."
        finally:
            if tls_sess is not None:
                try:
                    await tls_sess.close()
                except Exception:
                    pass

    async def fetch_guild_soundboard_sounds(guild_id):
        gid = str(guild_id or "").strip()
        if not is_valid_snowflake(gid):
            return False, [], "Invalid server ID."
        now_m = time.monotonic()
        if now_m < float(runtime_state.get("soundboard_blocked_until", 0.0)):
            return False, [], "Soundboard is cooling down after a Discord rate limit. Wait a moment."
        token = get_primary_account_token()
        if not token:
            return False, [], "Nighty's active Discord session token is unavailable."
        url = f"https://discord.com/api/v9/guilds/{gid}/soundboard-sounds"
        prim_launch_id = runtime_state.setdefault("primary_client_launch_id", str(uuid.uuid4()))
        headers = build_discord_rest_headers(token, platform="web", client_launch_id=prim_launch_id)
        tls_sess = _new_tls_rest_session()
        try:
            status_code, payload, retry_after = await _tls_rest_call("get", url, headers=headers, timeout_s=15, tls_session=tls_sess)
            if status_code != 200 or not isinstance(payload, dict):
                if status_code == 403:
                    return False, [], "Discord denied access to this server's soundboard."
                if status_code == 429:
                    runtime_state["soundboard_blocked_until"] = time.monotonic() + min(max(float(retry_after or 5.0), 2.0), 60.0)
                    return False, [], "Discord rate-limited the soundboard request. Try again in a moment."
                return False, [], f"Could not load soundboard sounds (HTTP {status_code})."
            items = []
            for raw in payload.get("items") or []:
                if not isinstance(raw, dict) or not raw.get("available", True):
                    continue
                sid = str(raw.get("sound_id") or "").strip()
                if not is_valid_snowflake(sid):
                    continue
                items.append({
                    "id": sid,
                    "name": str(raw.get("name") or sid)[:64],
                    "emoji": str(raw.get("emoji_name") or "").strip()[:8],
                    "guild_id": str(raw.get("guild_id") or gid),
                })
            items.sort(key=lambda x: x["name"].casefold())
            return True, items, ""
        except Exception as e:
            print(f"[VC Manager] Soundboard fetch failed: {sanitize_log_text(e)}", type_="ERROR")
            return False, [], "Could not load soundboard sounds."
        finally:
            if tls_sess is not None:
                try:
                    await tls_sess.close()
                except Exception:
                    pass

    async def play_soundboard_sound(channel, sound_id, source_guild_id=None):
        if not channel:
            return False, "Join a voice channel first."
        cid_s = str(getattr(channel, "id", "") or "").strip()
        if not is_valid_snowflake(cid_s):
            return False, "Invalid voice channel ID."
        sid = str(sound_id or "").strip()
        if not is_valid_snowflake(sid):
            return False, "Invalid soundboard sound ID."
        now_m = time.monotonic()
        if now_m < float(runtime_state.get("soundboard_blocked_until", 0.0)):
            return False, "Soundboard is cooling down after a Discord rate limit. Wait a moment."
        if (now_m - float(runtime_state.get("soundboard_last_play_at", 0.0))) < 1.5:
            return False, "Wait a moment before triggering another soundboard clip."
        runtime_state["soundboard_last_play_at"] = now_m
        token = get_primary_account_token()
        if not token:
            return False, "Nighty's active Discord session token is unavailable."
        url = f"https://discord.com/api/v9/channels/{cid_s}/send-soundboard-sound"
        prim_launch_id = runtime_state.setdefault("primary_client_launch_id", str(uuid.uuid4()))
        headers = build_discord_rest_headers(token, platform="web", json_body=True, client_launch_id=prim_launch_id)
        body = {"sound_id": sid}
        sgid = str(source_guild_id or getattr(getattr(channel, "guild", None), "id", "") or "").strip()
        if is_valid_snowflake(sgid):
            body["source_guild_id"] = sgid
        tls_sess = _new_tls_rest_session()
        try:
            status_code, _, retry_after = await _tls_rest_call("post", url, headers=headers, timeout_s=15, json_data=body, tls_session=tls_sess)
            if status_code in (200, 204):
                return True, ""
            if status_code == 403:
                return False, "Your account lacks Use Soundboard permission in this channel."
            if status_code == 429:
                runtime_state["soundboard_blocked_until"] = time.monotonic() + min(max(float(retry_after or 5.0), 2.0), 60.0)
                return False, "Discord rate-limited soundboard playback. Wait a moment."
            return False, f"Discord rejected the soundboard trigger (HTTP {status_code})."
        except Exception as e:
            print(f"[VC Manager] Soundboard trigger failed: {sanitize_log_text(e)}", type_="ERROR")
            return False, "Soundboard trigger request failed."
        finally:
            if tls_sess is not None:
                try:
                    await tls_sess.close()
                except Exception:
                    pass

    def format_duration(seconds):
        seconds = int(seconds)
        hours, remainder = divmod(seconds, 3600)
        minutes, secs = divmod(remainder, 60)
        if hours > 0:
            return f"{hours}h {minutes}m {secs}s"
        elif minutes > 0:
            return f"{minutes}m {secs}s"
        else:
            return f"{secs}s"

    def format_session_time(value, style="F"):
        if not value:
            return "Unknown"
        try:
            parsed = value if isinstance(value, datetime) else datetime.fromisoformat(
                str(value).replace("Z", "+00:00")
            )
            return f"<t:{int(parsed.timestamp())}:{style}>"
        except (TypeError, ValueError):
            return str(value)

    def format_channel_name(name):
        channel = "#" + str(name or "?").replace("\r", " ").replace("\n", " ")
        longest_ticks = max((len(run) for run in re.findall(r"`+", channel)), default=0)
        fence = "`" * (longest_ticks + 1)
        return f"{fence}{channel}{fence}"

    def record_session(channel, started_at):
        if not channel or not started_at:
            return
        ended_at = datetime.now()
        duration = max(0.0, (ended_at - started_at).total_seconds())
        entry = {
            "channel_id": str(channel.id),
            "channel_name": getattr(channel, "name", "Voice Channel"),
            "guild_name": getattr(getattr(channel, "guild", None), "name", "Unknown"),
            "start_time": started_at.isoformat(),
            "end_time": ended_at.isoformat(),
            "timestamp": ended_at.isoformat(),
            "duration_seconds": duration,
            "reason": "Left",
        }

        def _apply(data):
            data["total_vc_time_seconds"] = float(data.get("total_vc_time_seconds", 0.0)) + duration
            sessions = data.setdefault("sessions", [])
            sessions.append(entry)
            if len(sessions) > 500:
                data["sessions"] = sessions[-500:]

        update_data(_apply)

    def member_avatar_url(member, size=256):
        asset = getattr(member, "display_avatar", None) or getattr(member, "avatar", None)
        if not asset:
            return ""
        try:
            if hasattr(asset, "with_size"):
                asset = asset.with_size(size)
        except Exception:
            pass
        return safe_discord_asset_url(getattr(asset, "url", asset))

    def begin_participant_session(member, channel, started_at=None):
        bot_user = getattr(bot, "user", None)
        if not member or not channel or (bot_user and member.id == bot_user.id):
            return
        user_id = str(member.id)
        current = participant_sessions.get(user_id)
        if isinstance(current, dict) and str(current.get("channel_id") or "") == str(channel.id):
            current["name"] = str(getattr(member, "display_name", getattr(member, "name", "User")))
            current["avatar_url"] = member_avatar_url(member, 128)
            return
        if current:
            end_participant_session(user_id)
        participant_sessions[user_id] = {
            "user_id": user_id,
            "name": str(getattr(member, "display_name", getattr(member, "name", "User"))),
            "avatar_url": member_avatar_url(member, 128),
            "guild_id": str(getattr(getattr(channel, "guild", None), "id", "")),
            "guild_name": str(getattr(getattr(channel, "guild", None), "name", "Unknown Server")),
            "channel_id": str(channel.id),
            "channel_name": str(getattr(channel, "name", "Voice Channel")),
            "start_time": started_at if isinstance(started_at, datetime) else datetime.now(),
        }

    def _build_participant_session_record(active, ended_at=None):
        start_time = active.get("start_time")
        if not isinstance(start_time, datetime):
            try:
                start_time = datetime.fromisoformat(str(start_time))
            except (TypeError, ValueError):
                start_time = datetime.now()
        ended = ended_at if isinstance(ended_at, datetime) else datetime.now()
        return {
            "guild_id": str(active.get("guild_id") or ""),
            "guild_name": str(active.get("guild_name") or "Unknown Server"),
            "channel_id": str(active.get("channel_id") or ""),
            "channel_name": str(active.get("channel_name") or "Voice Channel"),
            "start_time": start_time.isoformat(),
            "end_time": ended.isoformat(),
            "duration_seconds": max(0.0, (ended - start_time).total_seconds()),
        }

    def _persist_participant_sessions(records):
        if not records:
            return

        def _apply(data):
            history = data.setdefault("participant_history", {})
            for user_id, active, session in records:
                entry = history.setdefault(str(user_id), {})
                entry["name"] = str(active.get("name") or entry.get("name") or "User")
                entry["avatar_url"] = str(active.get("avatar_url") or entry.get("avatar_url") or "")
                sessions = entry.get("sessions", [])
                if not isinstance(sessions, list):
                    sessions = []
                sessions.append(session)
                entry["sessions"] = [item for item in sessions if isinstance(item, dict)][-200:]
            if len(history) > 500:
                def _last_seen(kv):
                    sess = kv[1].get("sessions", []) if isinstance(kv[1], dict) else []
                    return str((sess[-1].get("end_time") or "") if sess and isinstance(sess[-1], dict) else "")
                ordered = sorted(history.items(), key=_last_seen, reverse=True)[:500]
                data["participant_history"] = dict(ordered)

        update_data(_apply)

    def end_participant_session(user_id, ended_at=None):
        active = participant_sessions.pop(str(user_id), None)
        if not isinstance(active, dict):
            return
        session = _build_participant_session_record(active, ended_at=ended_at)
        _persist_participant_sessions([(str(user_id), active, session)])

    def close_participant_sessions(channel_id=None):
        target_channel_id = str(channel_id) if channel_id is not None else None
        ended_at = datetime.now()
        batch = []
        for user_id, active in list(participant_sessions.items()):
            if target_channel_id is None or str(active.get("channel_id") or "") == target_channel_id:
                popped = participant_sessions.pop(user_id, None)
                if isinstance(popped, dict):
                    batch.append((user_id, popped, _build_participant_session_record(popped, ended_at=ended_at)))
        _persist_participant_sessions(batch)

    def sync_participant_sessions(channel, members=None):
        if not channel:
            close_participant_sessions()
            return
        bot_user = getattr(bot, "user", None)
        members = list(members if members is not None else (getattr(channel, "members", []) or []))
        present_ids = {
            str(member.id) for member in members
            if not bot_user or member.id != bot_user.id
        }
        ended_at = datetime.now()
        batch = []
        target_cid = str(channel.id)
        for user_id, active in list(participant_sessions.items()):
            active_cid = str(active.get("channel_id") or "")
            if active_cid != target_cid or user_id not in present_ids:
                popped = participant_sessions.pop(user_id, None)
                if isinstance(popped, dict):
                    batch.append((user_id, popped, _build_participant_session_record(popped, ended_at=ended_at)))
        _persist_participant_sessions(batch)
        for member in members:
            begin_participant_session(member, channel)

    def get_participant_session_history(user_id):
        user_id = str(user_id)
        entry = load_data().get("participant_history", {}).get(user_id, {})
        sessions = [
            dict(item) for item in entry.get("sessions", [])
            if isinstance(item, dict)
        ] if isinstance(entry, dict) else []
        active = participant_sessions.get(user_id)
        if isinstance(active, dict):
            start_time = active.get("start_time")
            if not isinstance(start_time, datetime):
                try:
                    start_time = datetime.fromisoformat(str(start_time))
                except (TypeError, ValueError):
                    start_time = datetime.now()
            sessions.append({
                "guild_id": str(active.get("guild_id") or ""),
                "guild_name": str(active.get("guild_name") or "Unknown Server"),
                "channel_id": str(active.get("channel_id") or ""),
                "channel_name": str(active.get("channel_name") or "Voice Channel"),
                "start_time": start_time.isoformat(),
                "duration_seconds": max(0.0, (datetime.now() - start_time).total_seconds()),
            })
        return sessions


    def get_channel_participant_entries(channel):
        """Return all users in a voice channel, including uncached guild voice states."""
        if not channel:
            return [], []
        guild = getattr(channel, "guild", None)
        target_cid = str(getattr(channel, "id", "") or "")
        by_id = {}
        resolved_members = []

        for m in list(getattr(channel, "members", []) or []):
            uid = str(getattr(m, "id", "") or "")
            if not uid:
                continue
            by_id[uid] = (m, getattr(m, "voice", None))
            resolved_members.append(m)

        voice_states = getattr(guild, "_voice_states", {}) if guild else {}
        if isinstance(voice_states, dict):
            for raw_uid, vs in list(voice_states.items()):
                sc = getattr(vs, "channel", None)
                sc_id = getattr(sc, "id", None)
                if sc_id is None:
                    sc_id = getattr(vs, "channel_id", None)
                if str(sc_id or "") != target_cid:
                    continue
                uid = str(raw_uid or "")
                if not uid or uid in by_id:
                    continue
                m = getattr(vs, "member", None)
                if m is None and guild and uid.isdigit():
                    m = guild.get_member(int(uid))
                if m is None and uid.isdigit() and hasattr(bot, "get_user"):
                    try:
                        m = bot.get_user(int(uid))
                    except Exception:
                        m = None
                by_id[uid] = (m, vs)
                if m is not None:
                    resolved_members.append(m)

        rows = []
        for uid, (m, vs) in by_id.items():
            flags = []
            if vs is not None:
                if getattr(vs, "mute", False):
                    flags.append("Server Mute")
                elif getattr(vs, "self_mute", False):
                    flags.append("Mute")
                if getattr(vs, "deaf", False):
                    flags.append("Server Deaf")
                elif getattr(vs, "self_deaf", False):
                    flags.append("Deaf")
                if getattr(vs, "self_stream", False) or getattr(vs, "streaming", False):
                    flags.append("Stream")
                if getattr(vs, "self_video", False):
                    flags.append("Camera")
            if m is not None:
                disp = str(getattr(m, "display_name", getattr(m, "global_name", getattr(m, "name", f"User {uid[-4:]}"))))
                uname = str(getattr(m, "name", ""))
                avatar = member_avatar_url(m, 128)
                is_bot = bool(getattr(m, "bot", False))
            else:
                disp = f"User {uid[-4:]}"
                uname = uid
                idx = (int(uid) >> 22) % 6 if uid.isdigit() else 0
                avatar = f"https://cdn.discordapp.com/embed/avatars/{idx}.png"
                is_bot = False
            rows.append({
                "id": uid,
                "name": disp,
                "username": uname,
                "avatar_url": avatar,
                "voice_state": " | ".join(flags) if flags else "Active",
                "flags": flags,
                "is_bot": is_bot,
            })
        rows.sort(key=lambda r: r["name"].casefold())
        return rows, resolved_members

    def get_primary_session_history(include_live=True):
        sessions = [
            dict(session) for session in load_data().get("sessions", [])
            if isinstance(session, dict)
        ]
        current = get_current_voice_channel()
        if include_live and current and connection_start_time:
            sessions.append({
                "channel_id": str(current.id),
                "channel_name": current.name,
                "guild_name": current.guild.name,
                "start_time": connection_start_time.isoformat(),
                "duration_seconds": max(
                    0.0,
                    (datetime.now() - connection_start_time).total_seconds(),
                ),
                "reason": "Active",
            })
        return sessions

    def compute_voice_analytics():
        """Compute top servers, channels, shared friends, and 24h peak hours."""
        data = load_data()
        sessions = get_primary_session_history(include_live=True)
        guild_totals = {}
        channel_totals = {}
        hour_buckets = [0.0] * 24
        today = datetime.now().date()
        day_keys = [(today - timedelta(days=offset)) for offset in range(6, -1, -1)]
        day_buckets = {d.isoformat(): 0.0 for d in day_keys}
        durations = []

        for session in sessions:
            try:
                dur = max(0.0, float(session.get("duration_seconds", 0) or 0))
            except (TypeError, ValueError):
                continue
            if not math.isfinite(dur):
                continue
            durations.append(dur)
            g_name = str(session.get("guild_name") or "Unknown Server")
            c_name = str(session.get("channel_name") or "Voice Channel")
            guild_totals[g_name] = guild_totals.get(g_name, 0.0) + dur
            c_key = f"#{c_name} ({g_name})"
            channel_totals[c_key] = channel_totals.get(c_key, 0.0) + dur
            start_raw = session.get("start_time")
            if start_raw:
                try:
                    dt = datetime.fromisoformat(str(start_raw).replace("Z", "+00:00"))
                    hour_buckets[dt.hour] += dur
                    d_iso = dt.date().isoformat()
                    if d_iso in day_buckets:
                        day_buckets[d_iso] += dur
                except (TypeError, ValueError):
                    pass

        friend_totals = {}
        for uid, entry in (data.get("participant_history") or {}).items():
            if not isinstance(entry, dict):
                continue
            f_name = str(entry.get("name") or f"User {uid}")
            total_shared = 0.0
            for item in entry.get("sessions", []):
                if not isinstance(item, dict):
                    continue
                try:
                    d = max(0.0, float(item.get("duration_seconds", 0) or 0))
                    if math.isfinite(d):
                        total_shared += d
                except (TypeError, ValueError):
                    pass
            if total_shared > 0:
                friend_totals[f_name] = friend_totals.get(f_name, 0.0) + total_shared

        total_seconds = sum(durations)
        longest_seconds = max(durations, default=0.0)
        average_seconds = (total_seconds / len(durations)) if durations else 0.0
        peak_hour = max(range(24), key=lambda h: hour_buckets[h]) if any(hour_buckets) else None
        peak_label = f"{peak_hour:02d}:00" if peak_hour is not None else "-"

        top_servers = [
            {"label": name, "seconds": sec}
            for name, sec in sorted(guild_totals.items(), key=lambda kv: kv[1], reverse=True)[:5]
        ]
        top_channels = [
            {"label": name, "seconds": sec}
            for name, sec in sorted(channel_totals.items(), key=lambda kv: kv[1], reverse=True)[:5]
        ]
        top_friends = [
            {"label": name, "seconds": sec}
            for name, sec in sorted(friend_totals.items(), key=lambda kv: kv[1], reverse=True)[:6]
        ]
        days_series = [
            {"label": d.strftime("%a"), "date": d.isoformat(), "seconds": day_buckets[d.isoformat()]}
            for d in day_keys
        ]
        return {
            "total_seconds": total_seconds,
            "session_count": len(durations),
            "longest_seconds": longest_seconds,
            "average_seconds": average_seconds,
            "peak_hour_label": peak_label,
            "hours": hour_buckets,
            "days": days_series,
            "top_servers": top_servers,
            "top_channels": top_channels,
            "top_friends": top_friends,
        }

    def get_bot_ws(guild_id=None):
        if hasattr(bot, "_get_websocket"):
            try:
                ws = bot._get_websocket(int(guild_id) if guild_id is not None else None)
                if ws:
                    return ws
            except Exception:
                pass
        ws = getattr(bot, "ws", None)
        if ws:
            return ws
        conn = getattr(bot, "_connection", None)
        if conn:
            if hasattr(conn, "_get_websocket") and guild_id is not None:
                try:
                    return conn._get_websocket(int(guild_id))
                except Exception:
                    pass
            for attr in ("ws", "_ws", "websocket"):
                ws = getattr(conn, attr, None)
                if ws:
                    return ws
        return getattr(bot, "_ws", None)

    async def send_stream_state(guild_id, channel_id, enabled):
        """Start or stop Discord Go Live without rewriting the voice state."""
        try:
            guild_id = str(guild_id).strip() if guild_id else None
            channel_id = str(channel_id).strip() if channel_id else None
            if not guild_id or not channel_id:
                return False

            ws = get_bot_ws(guild_id)
            if not ws:
                return False

            if as_bool(enabled):
                payload = {
                    "op": 18,
                    "d": {
                        "type": "guild",
                        "guild_id": guild_id,
                        "channel_id": channel_id,
                        "preferred_region": None
                    }
                }
            else:
                bot_user = getattr(bot, "user", None)
                user_id = getattr(bot_user, "id", None)
                if not user_id:
                    return False
                payload = {
                    "op": 19,
                    "d": {"stream_key": f"guild:{guild_id}:{channel_id}:{user_id}"}
                }

            if hasattr(ws, "send_as_json"):
                await ws.send_as_json(payload)
            elif hasattr(ws, "send_json"):
                await ws.send_json(payload)
            elif hasattr(ws, "socket") and hasattr(ws.socket, "send_str"):
                await ws.socket.send_str(json.dumps(payload))
            else:
                return False
            return True
        except Exception as e:
            print(f"[VC Manager] Error sending stream state: {sanitize_log_text(e)}", type_="ERROR")
            return False

    def schedule_primary_stream_start(guild_id, channel_id):
        nonlocal _primary_stream_pending_until
        guild_id, channel_id = str(guild_id), str(channel_id)
        _primary_stream_pending_until = time.monotonic() + 8.0
        existing = runtime_state.get("primary_stream_start")
        if existing and not existing.done():
            if runtime_state.get("primary_stream_target") == (guild_id, channel_id):
                return existing
            existing.cancel()

        async def start_after_join():
            await asyncio.sleep(4)
            if runtime_state.get("closed"):
                return False
            current = get_current_voice_channel()
            if not is_streaming or not current:
                return False
            if str(current.guild.id) != guild_id or str(current.id) != channel_id:
                return False
            return await send_stream_state(guild_id, channel_id, True)

        task = safe_create_task(start_after_join())
        runtime_state["primary_stream_start"] = task
        runtime_state["primary_stream_target"] = (guild_id, channel_id)
        return task

    async def send_voice_state(guild_id, channel_id, update_stream=False):
        nonlocal is_muted, is_deafened, is_streaming, is_camera_on
        requested_stream_state = bool(is_streaming)
        try:
            guild_id = str(guild_id).strip() if guild_id else None
            channel_id = str(channel_id).strip() if channel_id else None
            ws = get_bot_ws(guild_id)
            payload = {
                "op": 4,
                "d": {
                    "guild_id": guild_id,
                    "channel_id": channel_id,
                    "self_mute": bool(is_muted),
                    "self_deaf": bool(is_deafened),
                    "self_video": bool(is_camera_on)
                }
            }
            if ws:
                if hasattr(ws, "send_as_json"):
                    await ws.send_as_json(payload)
                    sent = True
                elif hasattr(ws, "send_json"):
                    await ws.send_json(payload)
                    sent = True
                elif hasattr(ws, "socket") and hasattr(ws.socket, "send_str"):
                    await ws.socket.send_str(json.dumps(payload))
                    sent = True
                elif hasattr(ws, "voice_state"):
                    await ws.voice_state(
                        int(guild_id) if guild_id else 0,
                        int(channel_id) if channel_id else None,
                        bool(is_muted),
                        bool(is_deafened)
                    )
                    sent = True
                else:
                    sent = False
            else:
                sent = False

            if not sent and guild_id:
                guild = bot.get_guild(int(guild_id))
                if guild and hasattr(guild, "change_voice_state"):
                    ch = bot.get_channel(int(channel_id)) if channel_id else None
                    await guild.change_voice_state(
                        channel=ch,
                        self_mute=bool(is_muted),
                        self_deaf=bool(is_deafened)
                    )
                    sent = True

            if not sent:
                return False

            if update_stream and guild_id and channel_id:
                return await send_stream_state(guild_id, channel_id, requested_stream_state)
            return True
        except Exception as e:
            print(f"[VC Manager] Error sending voice state: {sanitize_log_text(e)}", type_="ERROR")
            return False

    async def update_voice_state(mute=None, deaf=None, stream=None, video=None):
        nonlocal is_muted, is_deafened, is_streaming, is_camera_on, _primary_stream_pending_until
        runtime_state.pop("primary_control_save_error", None)
        cur = get_current_voice_channel()
        if not cur:
            return False

        old_state = (is_muted, is_deafened, is_streaming, is_camera_on)
        if mute is not None:
            is_muted = as_bool(mute)
        if deaf is not None:
            is_deafened = as_bool(deaf)
        if stream is not None:
            is_streaming = as_bool(stream)
        if video is not None:
            is_camera_on = as_bool(video)

        requested_stream_state = as_bool(stream) if stream is not None else None
        if requested_stream_state is True:
            _primary_stream_pending_until = time.monotonic() + 8.0
        elif requested_stream_state is False:
            _primary_stream_pending_until = 0.0
        if stream is not None and mute is None and deaf is None and video is None:
            res = await send_stream_state(cur.guild.id, cur.id, requested_stream_state)
        else:
            res = await send_voice_state(cur.guild.id, cur.id)
            if res and requested_stream_state is not None:
                res = await send_stream_state(cur.guild.id, cur.id, requested_stream_state)

        if not res:
            is_muted, is_deafened, is_streaming, is_camera_on = old_state
            _primary_stream_pending_until = 0.0
            update_all_ui(force=True)
            return False

        # VOICE_STATE_UPDATE may report the old stream value between gateway
        # writes. Keep the requested value until Discord sends the stream event.
        if requested_stream_state is not None:
            is_streaming = requested_stream_state

        def _save_controls(data):
            data["settings"]["muted"] = is_muted
            data["settings"]["deafened"] = is_deafened
            data["settings"]["streaming"] = is_streaming
            data["settings"]["camera_on"] = is_camera_on

        if not update_data(_save_controls):
            runtime_state["primary_control_save_error"] = (
                "Discord applied the control, but Nighty could not save it for the next restart. "
                "Check the scripts JSON folder permissions."
            )

        if is_mirror_controls:
            await sync_managed_voice_controls(
                mute=mute,
                deaf=deaf,
                stream=stream,
                video=video,
            )
        update_all_ui()
        return True

    async def sync_managed_voice_controls(mute=None, deaf=None, stream=None, video=None):
        """Apply the primary controls to connected managed accounts."""
        clients = [client for client in token_clients.values() if client.is_in_vc]
        if not clients:
            return 0, 0

        results = await asyncio.gather(
            *(
                client.set_voice_controls(
                    mute=mute,
                    deaf=deaf,
                    stream=stream,
                    video=video,
                )
                for client in clients
            ),
            return_exceptions=True,
        )
        updated = 0
        for client, result in zip(clients, results):
            if result is True:
                updated += 1
            elif isinstance(result, Exception):
                print(
                    f"[VC Manager] Could not sync voice controls for {client.name}: {sanitize_log_text(result)}",
                    type_="ERROR",
                )
                client._set_status(
                    "Control failed",
                    "Nighty could not update this account. Open the Nighty console for details.",
                )
        update_token_table_rows()
        return updated, len(clients)

    async def connect(guild_id, channel_id):
        nonlocal intentional_disconnect, active_channel
        intentional_disconnect = False
        prev_channel = get_current_voice_channel() or active_channel
        prev_guild_id = str(getattr(getattr(prev_channel, "guild", None), "id", "") or "")
        prev_channel_id = str(getattr(prev_channel, "id", "") or "")
        if prev_guild_id and (prev_guild_id != str(guild_id) or prev_channel_id != str(channel_id)):
            close_participant_sessions(getattr(prev_channel, "id", None))
            if connection_start_time:
                record_session(prev_channel, connection_start_time)
                set_connection_start(None)
        channel = bot.get_channel(int(channel_id)) if str(channel_id).isdigit() else None
        set_managed_target(guild_id, channel_id, getattr(channel, "name", "Voice Channel"))
        active_channel = channel
        sent = await send_voice_state(guild_id, channel_id)
        if not sent:
            active_channel = None
            set_managed_target()
        return sent

    async def disconnect_from_voice(intentional=True):
        nonlocal intentional_disconnect, active_channel, disconnect_task
        intentional_disconnect = intentional
        sent = False
        cached_channel = active_channel
        started_at = connection_start_time
        try:
            current = get_current_voice_channel()
            channel = current or cached_channel
            target_guild_id = str((managed_target or {}).get("guild_id") or "")
            if not target_guild_id:
                return False
        # Clear the clock before yielding to prevent duplicate session records.
            set_connection_start(None)
            sent = await send_voice_state(target_guild_id, None)
            if sent:
                close_participant_sessions(getattr(channel, "id", None))
                record_session(channel, started_at)
                if disconnect_task and not disconnect_task.done():
                    disconnect_task.cancel()
                disconnect_task = None
                runtime_state["disconnect_deadline_ts"] = None
                active_channel = None
                set_managed_target()
                if intentional:
                    save_reconnect_channel()
                if ui_refs:
                    update_all_ui()
            else:
                set_connection_start(started_at)
        except Exception as e:
            set_connection_start(started_at)
            print(f"[VC Manager] Disconnect failed: {sanitize_log_text(e)}", type_="ERROR")
        return sent

    async def sync_voice_state(update_ui=True):
        nonlocal active_channel, reconnect_target
        current = get_current_voice_channel()
        if current:
            active_channel = current
            save_reconnect_channel(current)
            reconnect_target = {
                "guild_id": str(current.guild.id),
                "channel_id": str(current.id),
                "channel_name": current.name
            }
            if connection_start_time is None:
                set_connection_start(datetime.now())
        else:
            active_channel = None
            set_connection_start(None)

        if update_ui and ui_refs:
            update_all_ui()
        return active_channel

    async def schedule_disconnect(minutes):
        nonlocal disconnect_task
        if disconnect_task and not disconnect_task.done():
            disconnect_task.cancel()
        disconnect_task = None
        runtime_state["disconnect_deadline_ts"] = None

        if minutes is None or minutes <= 0:
            try:
                update_all_ui()
            except (NameError, RuntimeError):
                pass
            return
        if not is_actually_connected():
            return

        runtime_state["disconnect_deadline_ts"] = time.time() + float(minutes) * 60

        async def timer():
            try:
                await asyncio.sleep(float(minutes) * 60)
                runtime_state["disconnect_deadline_ts"] = None
                if is_actually_connected():
                    await disconnect_from_voice(intentional=True)
            except asyncio.CancelledError:
                pass
            except Exception as e:
                print(f"[VC Manager] Auto-disconnect error: {sanitize_log_text(e)}", type_="ERROR")

        disconnect_task = safe_create_task(timer())
        try:
            update_all_ui()
        except (NameError, RuntimeError):
            pass

    # ==================== EVENT LISTENERS ====================

    @bot.listen("on_voice_state_update")
    async def handle_voice_state_update(member, before, after):
        nonlocal active_channel, reconnect_target, intentional_disconnect
        nonlocal is_muted, is_deafened, is_streaming, is_camera_on
        nonlocal _last_anti_move_at, _primary_stream_pending_until
        nonlocal last_watchlist_sighting, sniper_target

        if runtime_state.get("closed"):
            return

        bot_user = getattr(bot, "user", None)
        if not bot_user:
            return

        # 1. BOT SELF STATE CHANGE
        if member.id == bot_user.id:
            old_channel = before.channel if before else None
            new_channel = after.channel if after else None
            event_channel = new_channel or old_channel
            event_guild = getattr(event_channel, "guild", None)
            target_guild_id = str((managed_target or {}).get("guild_id") or "")
            target_channel_id = str((managed_target or {}).get("channel_id") or "")

            # Ignore voice activity started outside VC Manager.
            if not target_guild_id or not event_guild or str(event_guild.id) != target_guild_id:
                return

            # A move to another channel either snaps back (if Lock Channel is on) or ends the managed session.
            if new_channel and str(new_channel.id) != target_channel_id:
                if is_lock_channel and not intentional_disconnect:
                    if old_channel and str(old_channel.id) == target_channel_id:
                        close_participant_sessions(old_channel.id)
                        record_session(old_channel, connection_start_time)
                        set_connection_start(None)
                    now_mono = time.monotonic()
                    existing_snap = runtime_state.get("primary_snap_back")
                    if not existing_snap or existing_snap.done():
                        wait_s = max(0.6, pacing_anti_move - (now_mono - _last_anti_move_at))
                        _last_anti_move_at = now_mono
                        saved_guild = target_guild_id
                        saved_channel = target_channel_id

                        async def snap_back():
                            await asyncio.sleep(wait_s)
                            if runtime_state.get("closed") or not is_lock_channel or intentional_disconnect:
                                return
                            await connect(saved_guild, saved_channel)

                        runtime_state["primary_snap_back"] = safe_create_task(snap_back())
                    return
                if old_channel and str(old_channel.id) == target_channel_id:
                    close_participant_sessions(old_channel.id)
                    record_session(old_channel, connection_start_time)
                active_channel = None
                set_connection_start(None)
                set_managed_target()
                save_reconnect_channel()
                update_all_ui()
                return

            # Disconnected
            if not new_channel:
                close_participant_sessions(getattr(old_channel or active_channel, "id", None))
                record_session(old_channel or active_channel, connection_start_time)

                active_channel = None
                set_connection_start(None)

                # Auto reconnect with capped exponential backoff
                if not intentional_disconnect and is_auto_reconnect and reconnect_target:
                    existing_reconn = runtime_state.get("primary_reconnect_task")
                    if not existing_reconn or existing_reconn.done():
                        target_copy = dict(reconnect_target)

                        async def reconnect_later():
                            delay = max(1.0, float(pacing_reconnect_base))
                            while (
                                not runtime_state.get("closed")
                                and is_auto_reconnect
                                and not intentional_disconnect
                                and reconnect_target
                            ):
                                await asyncio.sleep(delay)
                                if (
                                    runtime_state.get("closed")
                                    or not is_auto_reconnect
                                    or intentional_disconnect
                                    or is_actually_connected()
                                ):
                                    return
                                if await connect(target_copy["guild_id"], target_copy["channel_id"]):
                                    for _ in range(15):
                                        await asyncio.sleep(0.4)
                                        if is_actually_connected():
                                            return
                                delay = min(delay * 2.0, 30.0)

                        runtime_state["primary_reconnect_task"] = safe_create_task(reconnect_later())

                intentional_disconnect = False
                if not is_auto_reconnect:
                    set_managed_target()
                    save_reconnect_channel()
                update_all_ui()
                return

            # Connected or switched
            if new_channel:
                joined_now = connection_start_time is None or not old_channel or old_channel.id != new_channel.id
                previous_controls = (
                    is_muted,
                    is_deafened,
                    is_streaming,
                    is_camera_on,
                )
                if old_channel and old_channel.id != new_channel.id and connection_start_time:
                    close_participant_sessions(old_channel.id)
                    record_session(old_channel, connection_start_time)
                    set_connection_start(datetime.now())
                active_channel = new_channel
                save_reconnect_channel(new_channel)
                reconnect_target = {
                    "guild_id": str(new_channel.guild.id),
                    "channel_id": str(new_channel.id),
                    "channel_name": new_channel.name
                }
                if connection_start_time is None:
                    set_connection_start(datetime.now())
                    saved_minutes = load_data().get("settings", {}).get("auto_disconnect_minutes")
                    if saved_minutes:
                        await schedule_disconnect(saved_minutes)

                is_muted = bool(getattr(after, "self_mute", False) or getattr(after, "mute", False))
                is_deafened = bool(getattr(after, "self_deaf", False) or getattr(after, "deaf", False))
                reported_stream = bool(
                    getattr(after, "self_stream", False) or getattr(after, "streaming", False)
                )
                if joined_now and is_streaming:
                    _primary_stream_pending_until = time.monotonic() + 8.0
                    schedule_primary_stream_start(new_channel.guild.id, new_channel.id)
                elif reported_stream or time.monotonic() >= _primary_stream_pending_until:
                    is_streaming = reported_stream
                is_camera_on = bool(getattr(after, "self_video", False))

                current_controls = (
                    is_muted,
                    is_deafened,
                    is_streaming,
                    is_camera_on,
                )
                if is_mirror_controls and current_controls != previous_controls:
                    await sync_managed_voice_controls(
                        mute=is_muted,
                        deaf=is_deafened,
                        stream=is_streaming,
                        video=is_camera_on,
                    )

                sync_participant_sessions(new_channel)
                update_all_ui()
                return

        # 2. OTHER MEMBER UPDATES
        cur = get_current_voice_channel()
        before_ch = getattr(before, "channel", None) if before else None
        after_ch = getattr(after, "channel", None) if after else None

        # Channel Capacity Sniper: join the instant a slot opens in the sniped channel.
        if (
            sniper_target
            and before_ch
            and str(before_ch.id) == str(sniper_target.get("channel_id") or "")
            and (not after_ch or str(after_ch.id) != str(before_ch.id))
        ):
            limit = int(getattr(before_ch, "user_limit", 0) or 0)
            members_now = len(get_channel_participant_entries(before_ch)[0])
            if limit == 0 or members_now < limit:
                sniped = dict(sniper_target)
                sniper_target = None
                try:
                    update_watchlist_sniper_ui()
                except (NameError, RuntimeError):
                    pass
                if await connect(sniped["guild_id"], sniped["channel_id"]):
                    tab.toast("Channel sniped", f"Slot opened in #{sniped['channel_name']}. Joining now.", "SUCCESS")
                return

        # Watchlist Alerts: toast when any watched user enters or switches voice channels.
        if (
            watchlist_ids
            and str(member.id) in watchlist_ids
            and after_ch
            and (not before_ch or str(before_ch.id) != str(after_ch.id))
        ):
            display = str(getattr(member, "display_name", getattr(member, "name", "User")))
            g_name = str(getattr(getattr(after_ch, "guild", None), "name", "Server"))
            last_watchlist_sighting = {
                "user_id": str(member.id),
                "name": display,
                "guild_id": str(after_ch.guild.id),
                "guild_name": g_name,
                "channel_id": str(after_ch.id),
                "channel_name": str(after_ch.name),
            }
            try:
                update_watchlist_sniper_ui()
            except (NameError, RuntimeError):
                pass
            tab.toast(f"Watchlist: {display}", f"Joined #{after_ch.name} in {g_name}.", "INFO")

        # Auto-follow can connect a disconnected primary account.
        if is_auto_follow and follow_target_id and str(member.id) == str(follow_target_id):
            target_channel = after_ch
            if target_channel and (not cur or target_channel.id != cur.id):
                await connect(target_channel.guild.id, target_channel.id)
                return

        if not cur:
            return

        before_channel = getattr(before, "channel", None) if before else None
        after_channel = getattr(after, "channel", None) if after else None
        was_here = before_channel and str(before_channel.id) == str(cur.id)
        is_here = after_channel and str(after_channel.id) == str(cur.id)
        if was_here and not is_here:
            end_participant_session(member.id)
            if is_activity_alerts:
                display = getattr(member, "display_name", getattr(member, "name", "User"))
                tab.toast("Voice activity", f"{display} left #{cur.name}.", "INFO")
        elif is_here and not was_here:
            begin_participant_session(member, cur)
            if is_activity_alerts:
                display = getattr(member, "display_name", getattr(member, "name", "User"))
                tab.toast("Voice activity", f"{display} joined #{cur.name}.", "INFO")
        elif is_here:
            begin_participant_session(member, cur)

        # Leave when alone check
        if is_leave_when_alone and was_here and not is_here:
            part_entries, _ = get_channel_participant_entries(cur)
            other_people = [
                p for p in part_entries
                if p["id"] != str(bot_user.id) and not p.get("is_bot", False)
            ]
            if not other_people:
                await disconnect_from_voice(intentional=True)
                return

        # Update participants table if related to active channel
        if (before and before.channel and before.channel.id == cur.id) or (after and after.channel and after.channel.id == cur.id):
            update_participants_table()

    runtime_state["listeners"].append(("on_voice_state_update", handle_voice_state_update))

    # ==================== SLASH COMMANDS + COMPONENTS V2 ====================

    # Nighty supplies its command and Discord objects when the script loads.
    try:
        discord_api = discord_bot
    except NameError:
        discord_api = None
    try:
        app_commands_api = app_commands
    except NameError:
        app_commands_api = None
    try:
        slash_command_api = slashCommand
    except NameError:
        slash_command_api = None
    try:
        slash_reply_api = slashReply
    except NameError:
        slash_reply_api = None
    try:
        slash_bot_app = bot_app
    except NameError:
        slash_bot_app = None

    # Retire only the group installed by VC Manager's old manual slash adapter.
    legacy_instances = getattr(bot, "_nighty_slash_active_instances", None)
    legacy_vc_instance = legacy_instances.pop("VCManager", None) if isinstance(legacy_instances, dict) else None
    if legacy_vc_instance and slash_bot_app:
        try:
            tree = slash_bot_app.tree
            old_group = tree.get_command("vc")
            if old_group and getattr(old_group, "description", None) == "Control VC Manager voice sessions":
                tree.remove_command("vc")
        except Exception as error:
            print(f"[VC Manager] Could not retire the old /vc group: {sanitize_log_text(error)}", type_="ERROR")

    if slash_bot_app and isinstance(previous_runtime, dict):
        for event_name, previous_listener in previous_runtime.get("app_listeners", ()):
            try:
                slash_bot_app.remove_listener(previous_listener, event_name)
            except Exception as error:
                print(f"[VC Manager] Could not remove a stale slash listener: {sanitize_log_text(error)}", type_="ERROR")
    runtime_state["app_listeners"] = []

    # Remove legacy VC text commands left in Nighty's registry after a reload.
    for legacy_command_name in (
        "joinvc", "vcload", "leavevc", "vcmute", "vcunmute",
        "vcdeafen", "vcundeafen", "vcstream", "vccamera",
        "vclist", "vchistory", "vchelp"
    ):
        try:
            bot.remove_command(legacy_command_name)
        except Exception:
            pass

    def get_slash_response_settings():
        defaults = {
            "ephemeral": True,
            "use_theme": True,
            "detailed_status": True
        }
        stored = load_data().get("settings", {}).get("slash_responses", {})
        if isinstance(stored, dict):
            for key in defaults:
                if key in stored:
                    defaults[key] = as_bool(stored[key])
        return defaults

    def save_slash_response_settings(settings):
        data = load_data()
        data.setdefault("settings", {})["slash_responses"] = {
            "ephemeral": bool(settings.get("ephemeral", True)),
            "use_theme": bool(settings.get("use_theme", True)),
            "detailed_status": bool(settings.get("detailed_status", True))
        }
        return save_data(data)

    def sync_command_settings_ui(settings=None):
        try:
            if ui_refs:
                update_all_ui()
        except (NameError, RuntimeError):
            pass

    def slash_theme_layout(content, footer=None):
        """Build Discord Components V2 using nes's Nighty V2 theme schema."""
        def limited_text(value):
            value = str(value or "")
            return value if len(value) <= 3900 else value[:3897] + "..."

        content = limited_text(content)
        theme_data = {}
        if get_slash_response_settings()["use_theme"]:
            try:
                theme_name = getConfigData().get("theme")
                theme_data = getThemeData(theme_name=theme_name) or {}
            except Exception:
                theme_data = {}

        v2 = theme_data.get("v2") if isinstance(theme_data, dict) else None
        if not isinstance(v2, dict) or not v2.get("enabled", False):
            v2 = {"color": theme_data.get("color", "#5865F2"), "layout": [{"text": "{content}"}]}

        color_value = v2.get("color", theme_data.get("color", "#5865F2"))
        no_accent_color = color_value is None or str(color_value).strip().lower() in {
            "", "0", "#000000", "000000", "black"
        }
        if not no_accent_color:
            try:
                accent_color = int(str(color_value).lstrip("#"), 16)
            except (TypeError, ValueError):
                accent_color = 0x5865F2

        children = []
        injected = False
        for layout_item in v2.get("layout", []):
            if not isinstance(layout_item, dict):
                continue
            if "text" in layout_item:
                value = str(layout_item.get("text") or "")
                injected = injected or "{content}" in value
                children.append({"type": 10, "content": limited_text(value.replace("{content}", content))})
            elif "section" in layout_item and isinstance(layout_item["section"], dict):
                section = layout_item["section"]
                value = str(section.get("text") or "")
                injected = injected or "{content}" in value
                thumbnail = str(section.get("thumbnail") or "").strip()
                if thumbnail.startswith(("https://", "http://")):
                    children.append({
                        "type": 9,
                        "components": [{"type": 10, "content": limited_text(value.replace("{content}", content))}],
                        "accessory": {"type": 11, "media": {"url": thumbnail}}
                    })
                else:
                    children.append({"type": 10, "content": limited_text(value.replace("{content}", content))})
            elif "image" in layout_item:
                image_url = str(layout_item.get("image") or "").strip()
                if image_url.startswith(("https://", "http://")):
                    children.append({
                        "type": 12,
                        "items": [{"media": {"url": image_url}}]
                    })
            elif "separator" in layout_item:
                spacing = 2 if str(layout_item.get("separator")).lower() == "large" else 1
                children.append({"type": 14, "divider": True, "spacing": spacing})

        if not injected:
            children.insert(0, {"type": 10, "content": content})
        if not children:
            children = [{"type": 10, "content": content}]
        if footer is not None:
            children = children[:37] + [
                {"type": 14, "divider": True, "spacing": 1},
                {"type": 10, "content": limited_text(footer)},
            ]
        container = {"type": 17, "components": children[:39]}
        if not no_accent_color:
            container["accent_color"] = accent_color
        return [container]

    def themed_layout_container(content, footer=None, title=None):
        """Render the active Themes V2 layout in a native interactive view."""
        body_marker = "\ue000VC_MANAGER_BODY\ue000"
        if not get_slash_response_settings()["use_theme"]:
            container = discord_api.ui.Container()
            if title:
                container.add_item(discord_api.ui.TextDisplay(f"# {title}"))
                container.add_item(discord_api.ui.Separator())
            container.add_item(discord_api.ui.TextDisplay(content or " "))
            if footer:
                container.add_item(discord_api.ui.Separator())
                container.add_item(discord_api.ui.TextDisplay(footer))
            return container

        theme = slash_theme_layout(body_marker if title else content, footer=footer)[0]
        accent = theme.get("accent_color")
        container = discord_api.ui.Container(accent_color=accent) if accent is not None else discord_api.ui.Container()
        def add_text(text, thumbnail_url=None):
            text = str(text or " ")
            if title and body_marker in text:
                heading = text.replace(body_marker, f"# {title}")
                if thumbnail_url:
                    container.add_item(discord_api.ui.Section(
                        discord_api.ui.TextDisplay(heading),
                        accessory=discord_api.ui.Thumbnail(thumbnail_url),
                    ))
                else:
                    container.add_item(discord_api.ui.TextDisplay(heading))
                container.add_item(discord_api.ui.Separator())
                container.add_item(discord_api.ui.TextDisplay(content or " "))
                return
            if thumbnail_url:
                container.add_item(discord_api.ui.Section(
                    discord_api.ui.TextDisplay(text),
                    accessory=discord_api.ui.Thumbnail(thumbnail_url),
                ))
            else:
                container.add_item(discord_api.ui.TextDisplay(text))

        for item in theme.get("components", [])[:35]:
            kind = item.get("type")
            if kind == 10:
                add_text(item.get("content") or " ")
            elif kind == 14:
                spacing_type = getattr(discord_api, "SeparatorSpacing", None)
                if spacing_type:
                    spacing = spacing_type.large if item.get("spacing") == 2 else spacing_type.small
                    container.add_item(discord_api.ui.Separator(spacing=spacing))
                else:
                    container.add_item(discord_api.ui.Separator())
            elif kind == 9:
                section_text = (item.get("components") or [{}])[0].get("content") or " "
                image_url = ((item.get("accessory") or {}).get("media") or {}).get("url")
                add_text(section_text, image_url)
            elif kind == 12:
                gallery = discord_api.ui.MediaGallery()
                for media in item.get("items", [])[:10]:
                    image_url = (media.get("media") or {}).get("url")
                    if image_url:
                        gallery.add_item(media=image_url)
                if gallery.items:
                    container.add_item(gallery)
        return container

    def no_mentions():
        allowed_mentions = getattr(discord_api, "AllowedMentions", None) if discord_api else None
        return allowed_mentions.none() if allowed_mentions and hasattr(allowed_mentions, "none") else None

    def effective_private(requested):
        try:
            config = getConfigData() or {}
        except Exception:
            config = {}
        return bool(
            requested
            or config.get("private")
            or config.get("force_private")
            or config.get("forcePrivate")
        )

    class VCSlashContext:
        """Slash API context with native Components V2 response support."""
        def __init__(self, interaction):
            self.interaction = interaction
            self._done = False
            self._ephemeral = get_slash_response_settings()["ephemeral"]

        @property
        def user(self):
            return getattr(self.interaction, "user", None)

        async def send_v2(self, title, description, ephemeral=None, footer=None):
            if ephemeral is None:
                ephemeral = get_slash_response_settings()["ephemeral"]
            if discord_api and getattr(getattr(discord_api, "ui", None), "LayoutView", None):
                view = discord_api.ui.LayoutView()
                view.add_item(themed_layout_container(description, footer=footer, title=title))
                return await self.send_layout(view, private=ephemeral)
            if callable(slash_reply_api):
                result = await slash_reply_api(self.interaction, description, title=title)
                self._done = True
                return result
            content = f"# {title}\n\n{description}" if title else description
            private = effective_private(ephemeral)
            kwargs = {"content": content, "ephemeral": private}
            mentions = no_mentions()
            if mentions is not None:
                kwargs["allowed_mentions"] = mentions
            if not self.interaction.response.is_done():
                return await self.interaction.response.send_message(**kwargs)
            return await self.interaction.followup.send(**kwargs)

        async def send_layout(self, view, private=None):
            if private is None:
                private = get_slash_response_settings()["ephemeral"]
            private = effective_private(private)
            response = self.interaction.response
            mentions = no_mentions()
            if not response.is_done():
                kwargs = {"view": view, "ephemeral": private}
                if mentions is not None:
                    kwargs["allowed_mentions"] = mentions
                result = await response.send_message(**kwargs)
            elif (
                response.type == discord_api.InteractionResponseType.deferred_channel_message
                and not self.interaction.extras.get("v2_placeholder_used")
            ):
                self.interaction.extras["v2_placeholder_used"] = True
                kwargs = {"view": view}
                if mentions is not None:
                    kwargs["allowed_mentions"] = mentions
                result = await self.interaction.edit_original_response(**kwargs)
            else:
                kwargs = {"view": view, "ephemeral": private}
                if mentions is not None:
                    kwargs["allowed_mentions"] = mentions
                result = await self.interaction.followup.send(**kwargs)
            self._done = True
            return result

        async def error(self, message):
            return await self.send_v2("VC Manager", message)

    class SlashAPI:
        """Keep existing command handlers while Nighty owns registration."""
        def __init__(self, label):
            self.label = label

        @property
        def available(self):
            return callable(slash_command_api)

        def _wrap(self, func):
            @functools.wraps(func)
            async def wrapper(interaction, *args, **kwargs):
                ctx = VCSlashContext(interaction)
                return await func(ctx, *args, **kwargs)

            try:
                signature = inspect.signature(func)
                params = list(signature.parameters.values())
                interaction_type = getattr(discord_api, "Interaction", None)
                wrapper.__signature__ = signature.replace(parameters=[
                    inspect.Parameter(
                        "interaction",
                        inspect.Parameter.POSITIONAL_OR_KEYWORD,
                        annotation=interaction_type
                    )
                ] + params[1:])
            except Exception:
                pass
            return wrapper

        def group(self, name, description):
            if not self.available:
                return None
            return SlashGroup(self, name, description)

    class SlashGroup:
        def __init__(self, api, name, description):
            self.api = api
            self.name = name
            self.description = description

        def command(self, name, description, describe=None):
            def decorator(func):
                handler = self.api._wrap(func)
                if describe and app_commands_api is not None:
                    try:
                        handler = app_commands_api.describe(**describe)(handler)
                    except Exception as e:
                        print(f"[VC Manager Slash] Option descriptions failed: {sanitize_log_text(e)}", type_="ERROR")
                def register(group_name):
                    return slash_command_api(
                        name=name,
                        description=description[:100],
                        group=group_name,
                        group_description=self.description,
                    )(handler)

                try:
                    return register(self.name)
                except Exception as error:
                    if self.name != "vc" or "already used by a built-in Nighty command" not in str(error):
                        raise
                    self.name = "vcmanager"
                    print(
                        "[VC Manager] Nighty reserves /vc. Use /vcmanager commands for this Nighty build.",
                        type_="ERROR",
                    )
                    return register(self.name)
            return decorator

    slash = SlashAPI(label="VCManager")
    vc_group = slash.group("vc", "Control VC Manager voice sessions") if slash.available else None
    if vc_group is None:
        print(
            "[VC Manager] Nighty's native slashCommand API is unavailable. Update Nighty, then reload the script. The VC Manager tab can still be used.",
            type_="ERROR",
        )

    async def slash_owner_only(ctx):
        caller_id = getattr(ctx.user, "id", None)
        owner_id = getattr(getattr(bot, "user", None), "id", None)
        if caller_id and owner_id and str(caller_id) == str(owner_id):
            return True
        await ctx.send_v2("VC Manager", "Only the Nighty account owner can control VC Manager.", ephemeral=True)
        return False

    def is_voice_channel(channel):
        if not channel or not getattr(channel, "guild", None):
            return False
        channel_type = str(getattr(channel, "type", "")).lower()
        return "voice" in channel_type or "stage" in channel_type or hasattr(channel, "bitrate")

    def extract_channel_id(raw_value):
        """Extract a numeric channel ID from a raw ID, <#mention>, or Discord channel URL."""
        text = str(raw_value or "").strip()
        if not text:
            return ""
        if text.isdigit():
            return text
        url_match = re.search(r"discord(?:app)?\.com/channels/(?:\d+|@me)/(\d{15,22})", text)
        if url_match:
            return url_match.group(1)
        mention_match = re.fullmatch(r"<#(\d{15,22})>", text)
        if mention_match:
            return mention_match.group(1)
        return ""

    def find_voice_channel(query, preferred_guild=None):
        query = str(query or "").strip()
        extracted_id = extract_channel_id(query)
        if extracted_id:
            channel = bot.get_channel(int(extracted_id))
            if is_voice_channel(channel):
                return channel
        guilds = list(getattr(bot, "guilds", []))
        if preferred_guild in guilds:
            guilds.remove(preferred_guild)
            guilds.insert(0, preferred_guild)
        candidates = []
        for guild in guilds:
            for channel in list(getattr(guild, "voice_channels", [])) + list(getattr(guild, "stage_channels", [])):
                channel_name = str(getattr(channel, "name", ""))
                if channel_name.casefold() == query.casefold():
                    return channel
                if query.casefold() in channel_name.casefold():
                    candidates.append(channel)
        return candidates[0] if len(candidates) == 1 else None

    if vc_group:
        @vc_group.command(
            name="join",
            description="Join a voice channel by ID or name",
            describe={"channel": "Voice channel ID or part of its name"}
        )
        async def slash_vc_join(ctx, channel: str):
            if not await slash_owner_only(ctx):
                return
            target = find_voice_channel(channel, getattr(ctx.interaction, "guild", None))
            if not target or not getattr(target, "guild", None):
                return await ctx.error(f"Could not find voice channel `{channel}`.")
            if not ctx.interaction.response.is_done():
                await ctx.interaction.response.defer(
                    thinking=True,
                    ephemeral=effective_private(ctx._ephemeral),
                )
            if await connect(target.guild.id, target.id):
                await ctx.send_v2("Connected", f"VC Manager joined {format_channel_name(target.name)} in **{target.guild.name}**.")
            else:
                await ctx.send_v2("Connection Failed", "Discord rejected the voice join request.")

        if app_commands_api is not None and hasattr(slash_vc_join, "autocomplete"):
            try:
                @slash_vc_join.autocomplete("channel")
                async def slash_vc_join_autocomplete(interaction, current: str):
                    caller_id = getattr(getattr(interaction, "user", None), "id", None)
                    owner_id = getattr(getattr(bot, "user", None), "id", None)
                    if not caller_id or not owner_id or str(caller_id) != str(owner_id):
                        return []
                    query = str(current or "").strip().casefold()
                    preferred_guild = getattr(interaction, "guild", None)
                    guilds = list(getattr(bot, "guilds", []))
                    if preferred_guild in guilds:
                        guilds.remove(preferred_guild)
                        guilds.insert(0, preferred_guild)
                    choices = []
                    for guild in guilds:
                        g_name = str(getattr(guild, "name", "Server"))
                        for ch in list(getattr(guild, "voice_channels", [])) + list(getattr(guild, "stage_channels", [])):
                            c_name = str(getattr(ch, "name", "Voice"))
                            c_id = str(getattr(ch, "id", ""))
                            haystack = f"{c_name} {g_name} {c_id}".casefold()
                            if query and query not in haystack:
                                continue
                            count = len(get_channel_participant_entries(ch)[0])
                            limit = int(getattr(ch, "user_limit", 0) or 0)
                            cap = str(limit) if limit > 0 else "∞"
                            label = f"#{c_name} ({count}/{cap}) - {g_name}"[:100]
                            choices.append(app_commands_api.Choice(name=label, value=c_id))
                            if len(choices) >= 25:
                                return choices
                    return choices
            except Exception as error:
                print(f"[VC Manager Slash] Join autocomplete skipped: {sanitize_log_text(error)}", type_="ERROR")

        @vc_group.command(
            name="load",
            description="Join and enable mute, deafen, stream, and camera",
            describe={"channel_id": "Numeric voice channel ID"}
        )
        async def slash_vc_load(ctx, channel_id: str):
            nonlocal is_muted, is_deafened, is_streaming, is_camera_on
            if not await slash_owner_only(ctx):
                return
            channel_id = str(channel_id or "").strip()
            target = find_voice_channel(channel_id) if channel_id.isdigit() else None
            guild = getattr(target, "guild", None)
            if not target or not guild:
                return await ctx.error(f"Could not find voice channel `{channel_id}`.")

            if not ctx.interaction.response.is_done():
                await ctx.interaction.response.defer(
                    thinking=True,
                    ephemeral=effective_private(ctx._ephemeral),
                )
            old_state = (is_muted, is_deafened, is_streaming, is_camera_on)
            is_muted = is_deafened = is_streaming = is_camera_on = True
            if not await connect(guild.id, target.id):
                is_muted, is_deafened, is_streaming, is_camera_on = old_state
                update_all_ui()
                return await ctx.send_v2("Connection Failed", "Discord rejected the voice join request.")

            joined = False
            for _ in range(100):
                current = get_current_voice_channel()
                if current and str(current.id) == str(target.id):
                    joined = True
                    break
                await asyncio.sleep(0.1)

            stream_started = False
            if joined:
                stream_task = schedule_primary_stream_start(guild.id, target.id)
                stream_started = bool(await stream_task)
                is_streaming = True
                def _save_load_ctrls(data):
                    data["settings"].update({
                        "muted": True,
                        "deafened": True,
                        "streaming": True,
                        "camera_on": True
                    })
                update_data(_save_load_ctrls)
            else:
                is_muted, is_deafened, is_streaming, is_camera_on = old_state
                set_managed_target()

            await sync_voice_state(update_ui=True)
            if joined and is_mirror_controls:
                await sync_managed_voice_controls(
                    mute=True,
                    deaf=True,
                    stream=True,
                    video=True,
                )

            if not joined:
                await ctx.send_v2("Connection Failed", f"Discord did not confirm {format_channel_name(target.name)}.")
            elif stream_started:
                await ctx.send_v2(
                    "Voice Channel Loaded",
                    f"Joined {format_channel_name(target.name)} with mute, deafen, stream, and camera enabled."
                )
            else:
                await ctx.send_v2(
                    "Voice Channel Loaded",
                    f"Joined {format_channel_name(target.name)} with mute, deafen, and camera. Screen share could not be started now; VC Manager kept it enabled for the next reconnect."
                )

        @vc_group.command(name="leave", description="Disconnect the VC Manager voice session")
        async def slash_vc_leave(ctx):
            if not await slash_owner_only(ctx):
                return
            if not is_actually_connected():
                return await ctx.error("VC Manager is not connected.")
            if not ctx.interaction.response.is_done():
                await ctx.interaction.response.defer(
                    thinking=True,
                    ephemeral=effective_private(ctx._ephemeral),
                )
            if await disconnect_from_voice(intentional=True):
                await ctx.send_v2("Disconnected", "VC Manager left the voice channel.")
            else:
                await ctx.error("Could not send the disconnect request.")

        async def slash_voice_set(ctx, setting, enabled, current_enabled):
            if not await slash_owner_only(ctx):
                return
            if not is_actually_connected():
                return await ctx.error("Connect through VC Manager first.")
            label = {
                "mute": "Microphone mute",
                "deaf": "Audio deafen",
                "stream": "Screen share",
                "video": "Camera"
            }[setting]
            if current_enabled == enabled:
                current_state = "enabled" if enabled else "disabled"
                return await ctx.send_v2(
                    label,
                    f"Already **{current_state}**.\n\n{label} was not changed."
                )
            if not ctx.interaction.response.is_done():
                await ctx.interaction.response.defer(
                    thinking=True,
                    ephemeral=effective_private(ctx._ephemeral),
                )
            kwargs = {setting: enabled}
            if await update_voice_state(**kwargs):
                state_text = "Enabled" if enabled else "Disabled"
                save_warning = runtime_state.pop("primary_control_save_error", "")
                description = f"**{state_text}**\n\n{label} is now {state_text.lower()}."
                if save_warning:
                    description += f"\n\n{save_warning}"
                await ctx.send_v2(label, description)
            else:
                await ctx.error("Discord rejected the voice-state update.")

        @vc_group.command(
            name="mute",
            description="Enable or disable microphone mute for the managed session",
            describe={"state": "Choose whether microphone mute should be enabled or disabled"}
        )
        async def slash_vc_mute(ctx, state: Literal["enable", "disable"]):
            await slash_voice_set(ctx, "mute", state == "enable", is_muted)

        @vc_group.command(
            name="deafen",
            description="Enable or disable audio deafen for the managed session",
            describe={"state": "Choose whether audio deafen should be enabled or disabled"}
        )
        async def slash_vc_deafen(ctx, state: Literal["enable", "disable"]):
            await slash_voice_set(ctx, "deaf", state == "enable", is_deafened)

        @vc_group.command(
            name="stream",
            description="Enable or disable screen share for the managed session",
            describe={"state": "Choose whether screen share should be enabled or disabled"}
        )
        async def slash_vc_stream(ctx, state: Literal["enable", "disable"]):
            await slash_voice_set(ctx, "stream", state == "enable", is_streaming)

        @vc_group.command(
            name="camera",
            description="Enable or disable camera video for the managed session",
            describe={"state": "Choose whether the camera should be enabled or disabled"}
        )
        async def slash_vc_camera(ctx, state: Literal["enable", "disable"]):
            await slash_voice_set(ctx, "video", state == "enable", is_camera_on)

        @vc_group.command(name="list", description="List users in the managed voice channel")
        async def slash_vc_list(ctx):
            if not await slash_owner_only(ctx):
                return
            current = get_current_voice_channel()
            if not current:
                return await ctx.error("Connect through VC Manager first.")
            entries, _ = get_channel_participant_entries(current)
            names = "\n".join(
                f"- **{item['name']}** (`{item['id']}`) · {item['voice_state']}"
                for item in entries
            )
            await ctx.send_v2(
                format_channel_name(current.name),
                f"**Participants:** {len(entries)}\n{names or 'No active users'}"
            )

        def history_page(page):
            sessions = get_primary_session_history(include_live=True)
            if not sessions:
                return "No voice sessions.", 1, 1, 0
            page_size = 5
            total_pages = max(1, math.ceil(len(sessions) / page_size))
            page = min(max(int(page), 1), total_pages)
            page_sessions = list(reversed(sessions))[(page - 1) * page_size:page * page_size]
            lines = [
                f"{format_channel_name(session.get('channel_name', '?'))} in **{session.get('guild_name', '?')}**\n"
                f"**Joined:** {format_session_time(session.get('start_time'))}\n"
                f"**Left:** {format_session_time(session.get('end_time') or session.get('timestamp')) if (session.get('end_time') or session.get('timestamp')) else 'Still connected'}\n"
                f"**Duration:** {format_duration(session.get('duration_seconds', 0))}"
                for session in page_sessions
            ]
            content = "\n\n".join(lines)
            return content, page, total_pages, len(sessions)

        _LayoutViewBase = getattr(getattr(discord_api, "ui", None), "LayoutView", None)

        class HistoryView(_LayoutViewBase or object):
            def __init__(self, owner_id, page=1):
                super().__init__(timeout=300)
                self.owner_id = str(owner_id)
                self.page = page
                self.render()

            def render(self):
                self.clear_items()
                content, self.page, total_pages, session_count = history_page(self.page)
                previous = discord_api.ui.Button(
                    label="<", style=discord_api.ButtonStyle.secondary,
                    disabled=self.page <= 1,
                )
                position = discord_api.ui.Button(
                    label=f"{self.page} / {total_pages}",
                    style=discord_api.ButtonStyle.secondary, disabled=True,
                )
                following = discord_api.ui.Button(
                    label=">", style=discord_api.ButtonStyle.secondary,
                    disabled=self.page >= total_pages,
                )
                previous.callback = self.on_previous
                following.callback = self.on_next
                container = themed_layout_container(
                    content,
                    footer=f"**Sessions:** {session_count}",
                    title="Voice Session History",
                )
                container.add_item(discord_api.ui.ActionRow(previous, position, following))
                self.add_item(container)

            async def change_page(self, interaction, delta):
                if str(getattr(getattr(interaction, "user", None), "id", "")) != self.owner_id:
                    await interaction.response.send_message(
                        "Only the Nighty account owner can use these buttons.", ephemeral=True,
                    )
                    return
                self.page += delta
                self.render()
                kwargs = {"view": self}
                mentions = no_mentions()
                if mentions is not None:
                    kwargs["allowed_mentions"] = mentions
                await interaction.response.edit_message(**kwargs)

            async def on_previous(self, interaction):
                await self.change_page(interaction, -1)

            async def on_next(self, interaction):
                await self.change_page(interaction, 1)

        @vc_group.command(
            name="history",
            description="Browse saved VC Manager sessions",
            describe={"page": "History page number, starting at 1"},
        )
        async def slash_vc_history(ctx, page: int = 1):
            if not await slash_owner_only(ctx):
                return
            if not ctx.interaction.response.is_done():
                await ctx.interaction.response.defer(
                    thinking=True,
                    ephemeral=effective_private(get_slash_response_settings()["ephemeral"]),
                )
            if _LayoutViewBase is None:
                content, cur_page, total_pages, session_count = history_page(page)
                return await ctx.send_v2(
                    f"Voice Session History ({cur_page}/{total_pages})",
                    f"{content}\n\n**Sessions:** {session_count}",
                )
            await ctx.send_layout(HistoryView(ctx.user.id, page))

        @vc_group.command(name="status", description="Show the managed voice connection state")
        async def slash_vc_status(ctx):
            if not await slash_owner_only(ctx):
                return
            current = get_current_voice_channel()
            if not current:
                return await ctx.send_v2("VC Manager Status", "**State:** Disconnected")
            session_seconds = (
                (datetime.now() - connection_start_time).total_seconds()
                if connection_start_time else 0
            )
            slash_settings = get_slash_response_settings()
            if not slash_settings["detailed_status"]:
                return await ctx.send_v2(
                    "VC Manager Status",
                    f"**State:** Connected\n**Channel:** {format_channel_name(current.name)}"
                )
            await ctx.send_v2(
                "VC Manager Status",
                f"**State:** Connected\n**Server:** {current.guild.name}\n"
                f"**Channel:** {format_channel_name(current.name)}\n**Channel ID:** `{current.id}`\n"
                f"**Session:** {format_duration(session_seconds)}\n"
                f"**Started:** {format_session_time(connection_start_time, 'R')}"
            )

        @vc_group.command(name="stats", description="Show tracked VC Manager voice statistics")
        async def slash_vc_stats(ctx):
            if not await slash_owner_only(ctx):
                return

            data = load_data()
            sessions = [
                session for session in data.get("sessions", [])
                if isinstance(session, dict)
            ]
            completed_durations = []
            for session in sessions:
                try:
                    duration = max(0.0, float(session.get("duration_seconds", 0) or 0))
                except (TypeError, ValueError):
                    continue
                if math.isfinite(duration):
                    completed_durations.append(duration)

            current = get_current_voice_channel()
            live_seconds = (
                max(0.0, (datetime.now() - connection_start_time).total_seconds())
                if current and connection_start_time else 0.0
            )
            try:
                recorded_total = max(0.0, float(data.get("total_vc_time_seconds", 0) or 0))
            except (TypeError, ValueError):
                recorded_total = sum(completed_durations)

            total_seconds = recorded_total + live_seconds
            longest_seconds = max(completed_durations + ([live_seconds] if live_seconds else []), default=0)
            average_seconds = (
                sum(completed_durations) / len(completed_durations)
                if completed_durations else 0
            )
            server_count = len({
                str(session.get("guild_name") or session.get("guild_id") or "").strip()
                for session in sessions
                if str(session.get("guild_name") or session.get("guild_id") or "").strip()
            })
            connected_accounts = sum(client.is_in_vc for client in token_clients.values())
            current_text = (
                f"{format_channel_name(current.name)} in {current.guild.name}"
                if current else "Disconnected"
            )
            started_text = (
                f"**Started:** {format_session_time(connection_start_time, 'R')}\n"
                if current and connection_start_time else ""
            )

            await ctx.send_v2(
                "VC Manager Statistics",
                f"**Total voice time:** {format_duration(total_seconds)}\n"
                f"**Current session:** {format_duration(live_seconds)}\n"
                f"{started_text}"
                f"**Current channel:** {current_text}\n"
                f"**Completed sessions:** {len(completed_durations)}\n"
                f"**Longest session:** {format_duration(longest_seconds)}\n"
                f"**Average session:** {format_duration(average_seconds)}\n"
                f"**Servers visited:** {server_count}\n"
                f"**Managed accounts connected:** {connected_accounts} / {len(token_clients)}"
            )

        class SettingsView(_LayoutViewBase or object):
            SETTING_ROWS = (
                ("ephemeral", "Ephemeral responses", "Only you can see command replies"),
                ("use_theme", "Nighty V2 theme", "Use the active Components V2 theme"),
                ("detailed_status", "Detailed status", "Show server, channel ID, and session details"),
            )

            def __init__(self, owner_id, notice=""):
                super().__init__(timeout=300)
                self.owner_id = str(owner_id)
                self.notice = notice
                self.render()

            @staticmethod
            def setting_label(value):
                return "Enabled" if value else "Disabled"

            def render(self):
                self.clear_items()
                settings = get_slash_response_settings()
                lines = [
                    f"**{label}:** {self.setting_label(settings[key])}"
                    for key, label, _ in self.SETTING_ROWS
                ]
                if self.notice:
                    lines.extend(("", self.notice))
                lines.extend(("", "Choose Enabled or Disabled from each menu. Privacy changes apply to the next response."))
                container = themed_layout_container(
                    "\n".join(lines),
                    title="VC Manager Settings",
                )

                for setting_key, label, description in self.SETTING_ROWS:
                    current = bool(settings[setting_key])
                    select = discord_api.ui.Select(
                        placeholder=label,
                        min_values=1,
                        max_values=1,
                        options=[
                            discord_api.SelectOption(
                                label="Enabled",
                                value="enabled",
                                description=description,
                                default=current,
                            ),
                            discord_api.SelectOption(
                                label="Disabled",
                                value="disabled",
                                description=f"Turn off {label.lower()}",
                                default=not current,
                            ),
                        ],
                    )

                    async def update_setting(interaction, key=setting_key, setting_label=label, control=select):
                        if str(getattr(getattr(interaction, "user", None), "id", "")) != self.owner_id:
                            await interaction.response.send_message(
                                "Only the Nighty account owner can change these settings.",
                                ephemeral=True,
                            )
                            return
                        await interaction.response.defer()
                        latest = get_slash_response_settings()
                        previous = bool(latest[key])
                        enabled = bool(control.values and control.values[0] == "enabled")
                        if previous == enabled:
                            self.notice = f"{setting_label} is already **{self.setting_label(enabled).lower()}**."
                        else:
                            latest[key] = enabled
                            if save_slash_response_settings(latest):
                                sync_command_settings_ui(latest)
                                self.notice = f"Saved **{setting_label}** as **{self.setting_label(enabled).lower()}**."
                            else:
                                self.notice = f"Could not save **{setting_label}**. Check Nighty's file access and try again."
                        self.render()
                        kwargs = {"view": self}
                        mentions = no_mentions()
                        if mentions is not None:
                            kwargs["allowed_mentions"] = mentions
                        await interaction.edit_original_response(**kwargs)

                    select.callback = update_setting
                    container.add_item(discord_api.ui.ActionRow(select))
                self.add_item(container)

        @vc_group.command(
            name="settings",
            description="View or update slash response settings",
            describe={
                "ephemeral": "True makes slash responses visible only to you",
                "theme": "True applies your active Nighty Components V2 theme",
                "detailed": "True includes IDs, server names, and session time in status"
            }
        )
        async def slash_vc_settings(
            ctx,
            ephemeral: bool = None,
            theme: bool = None,
            detailed: bool = None
        ):
            if not await slash_owner_only(ctx):
                return
            settings = get_slash_response_settings()
            changed = []
            if ephemeral is not None:
                settings["ephemeral"] = ephemeral
                changed.append("Ephemeral responses")
            if theme is not None:
                settings["use_theme"] = theme
                changed.append("Nighty V2 theme")
            if detailed is not None:
                settings["detailed_status"] = detailed
                changed.append("Detailed status")
            if changed:
                if not save_slash_response_settings(settings):
                    return await ctx.error(
                        "Nighty could not save the command settings. Check its file access and try again."
                    )
            sync_command_settings_ui(settings)
            notice = "Saved the command options." if changed else ""
            if _LayoutViewBase is None:
                summary = "\n".join(
                    f"**{label}:** {'Enabled' if settings[key] else 'Disabled'}"
                    for key, label, _ in SettingsView.SETTING_ROWS
                )
                if notice:
                    summary += f"\n\n{notice}"
                return await ctx.send_v2("VC Manager Command Settings", summary)
            await ctx.send_layout(SettingsView(ctx.user.id, notice=notice))

        @vc_group.command(
            name="alts",
            description="Monitor, verify, or control all managed alt accounts",
            describe={
                "action": "Status, join all, leave all, reconnect all, check all, watch stream, or unwatch",
                "target": "Streamer user ID or @mention (optional for watch)",
            }
        )
        async def slash_vc_alts(
            ctx,
            action: Literal["status", "join_all", "leave_all", "reconnect_all", "check_all", "watch", "unwatch"] = "status",
            target: Optional[str] = None,
        ):
            if not await slash_owner_only(ctx):
                return
            if not token_clients:
                return await ctx.send_v2("Managed Accounts", "No managed accounts saved. Add one in the VC Manager tab.")
            if not ctx.interaction.response.is_done():
                await ctx.interaction.response.defer(
                    thinking=True,
                    ephemeral=effective_private(ctx._ephemeral),
                )

            if action == "status":
                lines = []
                for client in token_clients.values():
                    ping_part = f" · `{client.latency_ms}ms`" if isinstance(client.latency_ms, int) else ""
                    uptime_part = ""
                    if client.voice_session_started_at and client.is_in_vc:
                        secs = max(0.0, (datetime.now() - client.voice_session_started_at).total_seconds())
                        uptime_part = f" · {format_duration(secs)}"
                    state = client.status
                    if client.is_in_vc and client.current_channel_id:
                        _, ch_name = client._voice_target_names(client.current_guild_id, client.current_channel_id)
                        state = f"Connected to {format_channel_name(ch_name)}"
                    lines.append(f"- **{client.name}**: {state}{ping_part}{uptime_part}" + (f" · Viewing `{client.watching_streamer_name or client.watching_streamer_id}`" if client.watching_streamer_id else ""))
                reconn_label = "Enabled" if is_alt_auto_reconnect else "Disabled"
                await ctx.send_v2(
                    "Managed Accounts",
                    f"**Alt Auto-Reconnect:** {reconn_label}\n\n" + "\n".join(lines),
                )
                return

            if action == "join_all":
                if runtime_state.get("bulk_action_busy"):
                    return await ctx.send_v2("Managed Accounts", "Another bulk action is already running. Wait for it to finish.")
                runtime_state["bulk_action_busy"] = True
                try:
                    total = len(token_clients)
                    async def _staggered_slash_join(delay_s, cl, g_id, c_id):
                        if delay_s > 0:
                            await asyncio.sleep(delay_s)
                        return await cl.join_vc(
                            g_id, c_id,
                            mute=bulk_voice_state["mute"],
                            deaf=bulk_voice_state["deaf"],
                            stream=bulk_voice_state["stream"],
                            video=bulk_voice_state["video"],
                        )
                    jobs = []
                    cum_delay = 0.0
                    for tid, client in token_clients.items():
                        g_id, c_id, _ = resolve_token_join_destination(tid)
                        if g_id and c_id:
                            jobs.append(_staggered_slash_join(cum_delay, client, g_id, c_id))
                            cum_delay += random.uniform(pacing_join_min, max(pacing_join_min, pacing_join_max))
                    results = await asyncio.gather(*jobs, return_exceptions=True) if jobs else []
                    joined_count = sum(r is True for r in results)
                    update_token_table_rows()
                    await ctx.send_v2("Managed Accounts", f"Joined **{joined_count} / {total}** managed accounts.")
                finally:
                    runtime_state["bulk_action_busy"] = False
                return

            if action == "leave_all":
                targets = [c for c in token_clients.values() if c.is_in_vc or c.desired_channel_id]
                if not targets:
                    return await ctx.send_v2("Managed Accounts", "No managed accounts are connected.")
                results = await asyncio.gather(*(c.leave_vc() for c in targets), return_exceptions=True)
                left_count = sum(r is True for r in results)
                update_token_table_rows()
                await ctx.send_v2("Managed Accounts", f"Disconnected **{left_count} / {len(targets)}** managed accounts.")
                return

            if action == "reconnect_all":
                clients_list = list(token_clients.values())
                results = await asyncio.gather(*(c.force_reconnect() for c in clients_list), return_exceptions=True)
                ok_count = sum(r is True for r in results)
                update_token_table_rows()
                await ctx.send_v2("Managed Accounts", f"Reconnected **{ok_count} / {len(clients_list)}** gateways.")
                return

            if action == "check_all":
                if runtime_state.get("bulk_action_busy"):
                    return await ctx.send_v2("Token Health Check", "Another bulk action is already running. Wait for it to finish.")
                runtime_state["bulk_action_busy"] = True
                try:
                    clients_list = list(token_clients.values())
                    healthy = 0
                    flagged_lines = []
                    rate_limited = False
                    for idx, client in enumerate(clients_list):
                        if idx > 0:
                            await asyncio.sleep(1.0)
                        ok, _, err = await verify_discord_token(
                            client.token,
                            platform=client.platform,
                            device_vendor_id=client.device_vendor_id,
                            client_launch_id=client.client_launch_id,
                        )
                        if ok:
                            healthy += 1
                            client._terminal_failure = False
                        else:
                            if "rate-limited" in err.lower():
                                rate_limited = True
                                flagged_lines.append(f"- **{client.name}**: {err} (stopped check early to avoid rate limits)")
                                break
                            if "rejected this token" in err.lower():
                                client._terminal_failure = True
                                client._set_status("Token rejected", err)
                            else:
                                client._set_status("Check failed", err)
                            flagged_lines.append(f"- **{client.name}**: {err}")
                    update_token_table_rows()
                    summary = f"**Healthy:** {healthy} / {len(clients_list)}"
                    if rate_limited:
                        summary += " (paused on Discord 429)"
                    if flagged_lines:
                        summary += "\n\n**Flagged:**\n" + "\n".join(flagged_lines)
                    await ctx.send_v2("Token Health Check", summary)
                finally:
                    runtime_state["bulk_action_busy"] = False
                return

            if action == "watch":
                cur_vc = get_current_voice_channel()
                target_uid = None
                target_name = ""
                if target is not None and str(target).strip():
                    digits = re.sub(r"[^0-9]+", "", str(target))
                    if not is_valid_snowflake(digits):
                        return await ctx.send_v2("View Stream", "Invalid target. Pass a valid user ID or @mention.")
                    target_uid = digits
                if not target_uid and cur_vc:
                    p_entries, _ = get_channel_participant_entries(cur_vc)
                    streamer = next((p for p in p_entries if "Stream" in (p.get("flags") or [])), None)
                    if streamer:
                        target_uid = str(streamer.get("id") or "")
                        target_name = str(streamer.get("name") or "")
                if not target_uid:
                    return await ctx.send_v2("View Stream", "No active stream found. Pass a streamer user ID or join a channel with an active stream.")
                target_cid = str(cur_vc.id) if cur_vc else None
                if cur_vc and not target_name:
                    m_obj = cur_vc.guild.get_member(int(target_uid)) if getattr(cur_vc, "guild", None) else None
                    if m_obj:
                        target_name = str(getattr(m_obj, "display_name", getattr(m_obj, "name", "")))
                if not target_name and hasattr(bot, "get_user"):
                    u_obj = bot.get_user(int(target_uid))
                    if u_obj:
                        target_name = str(getattr(u_obj, "display_name", getattr(u_obj, "name", "")))

                def _has_target_stream(cl):
                    ccid_s = str(cl.current_channel_id or "")
                    if not ccid_s:
                        return False
                    if target_uid in cl._channel_streamers.get(ccid_s, ()):
                        return True
                    ch_obj = bot.get_channel(int(ccid_s)) if ccid_s.isascii() and ccid_s.isdigit() else None
                    if ch_obj:
                        entries, _ = get_channel_participant_entries(ch_obj)
                        return any(str(e.get("id") or "") == target_uid and "Stream" in (e.get("flags") or []) for e in entries)
                    return False

                eligible = [
                    c for c in token_clients.values()
                    if c.is_in_vc
                    and c.current_channel_id
                    and str(c.user_id or "") != target_uid
                    and (str(c.current_channel_id) == target_cid if target_cid else _has_target_stream(c))
                ]
                if not eligible:
                    return await ctx.send_v2("View Stream", "No managed accounts are connected to that streamer's voice channel.")
                results = await asyncio.gather(*(c.watch_stream(target_uid, target_name) for c in eligible), return_exceptions=True)
                ok_count = sum(r is True for r in results)
                update_token_table_rows()
                safe_label = re.sub(r"[\r\n`*_~|<>]+", " ", str(target_name or target_uid)).strip()[:80] or target_uid
                await ctx.send_v2("View Stream", f"**{ok_count} / {len(eligible)}** managed account(s) now viewing **{safe_label}**'s stream.")
                return

            if action == "unwatch":
                watching = [c for c in token_clients.values() if c.watching_stream_key]
                if not watching:
                    return await ctx.send_v2("View Stream", "No managed accounts are viewing a stream.")
                results = await asyncio.gather(*(c.stop_watching_stream(send_packet=True) for c in watching), return_exceptions=True)
                ok_count = sum(r is True for r in results)
                update_token_table_rows()
                await ctx.send_v2("View Stream", f"Stopped **{ok_count} / {len(watching)}** managed account(s) from viewing streams.")

        @vc_group.command(
            name="lock",
            description="Lock the managed voice channel to snap back if dragged",
            describe={"state": "Enable or disable channel lock (anti-move)"}
        )
        async def slash_vc_lock(ctx, state: Literal["enable", "disable"]):
            nonlocal is_lock_channel
            if not await slash_owner_only(ctx):
                return
            enabled = state == "enable"
            is_lock_channel = enabled
            data = load_data()
            data["settings"]["lock_channel"] = enabled
            save_data(data)
            if ui_refs:
                update_all_ui()
            await ctx.send_v2(
                "Channel Lock",
                f"Channel lock (anti-move) is now **{'enabled' if enabled else 'disabled'}**.",
            )

        @vc_group.command(
            name="follow",
            description="Follow a user between voice channels, or pass 'off' to disable",
            describe={"user_id": "Discord user ID to follow, or 'off' to stop following"}
        )
        async def slash_vc_follow(ctx, user_id: str = "off"):
            nonlocal is_auto_follow, follow_target_id
            if not await slash_owner_only(ctx):
                return
            raw = str(user_id or "").strip()
            if raw.lower() in ("", "off", "disable", "none", "stop"):
                is_auto_follow = False
                data = load_data()
                data["settings"]["auto_follow"] = False
                save_data(data)
                if ui_refs:
                    update_all_ui()
                return await ctx.send_v2("Auto-Follow", "Auto-follow disabled.")
            cleaned = re.sub(r"\D", "", raw)
            if not cleaned:
                return await ctx.error("Enter a valid Discord user ID or `off`.")
            is_auto_follow = True
            follow_target_id = cleaned
            data = load_data()
            data["settings"]["auto_follow"] = True
            data["settings"]["follow_target_id"] = cleaned
            save_data(data)
            if ui_refs:
                update_all_ui()
            await ctx.send_v2("Auto-Follow", f"Now following user `{cleaned}`.")

        @vc_group.command(
            name="timer",
            description="Set or clear the auto-disconnect timer (0 to 120 minutes)",
            describe={"minutes": "Minutes until disconnect (0 disables the timer)"}
        )
        async def slash_vc_timer(ctx, minutes: int):
            nonlocal pending_timer_minutes
            if not await slash_owner_only(ctx):
                return
            mins = timer_minutes(minutes)
            pending_timer_minutes = mins
            data = load_data()
            data["settings"]["auto_disconnect_minutes"] = mins if mins > 0 else None
            save_data(data)
            await schedule_disconnect(mins)
            msg = f"Disconnect timer set to **{mins} min**." if mins > 0 else "Disconnect timer disabled."
            await ctx.send_v2("Disconnect Timer", msg)

        @vc_group.command(
            name="preset",
            description="Save, load, list, or delete quick voice presets",
            describe={
                "action": "Action to run on presets",
                "name": "Preset name (required for save, load, and delete)"
            }
        )
        async def slash_vc_preset(
            ctx,
            action: Literal["list", "save", "load", "delete"] = "list",
            name: str = "",
        ):
            nonlocal is_muted, is_deafened, is_streaming, is_camera_on
            if not await slash_owner_only(ctx):
                return
            preset_name = str(name or "").strip()[:32]
            data = load_data()
            presets = data.setdefault("presets", {})

            if action == "list":
                if not presets:
                    return await ctx.send_v2("Voice Presets", "No presets saved. Join a channel and run `/vc preset save <name>`.")
                lines = []
                for p_name, entry in presets.items():
                    flags = []
                    if entry.get("muted"):
                        flags.append("Mute")
                    if entry.get("deafened"):
                        flags.append("Deaf")
                    if entry.get("streaming"):
                        flags.append("Stream")
                    if entry.get("camera_on"):
                        flags.append("Camera")
                    flag_text = ", ".join(flags) if flags else "Open mic"
                    lines.append(
                        f"- **{p_name}**: {format_channel_name(entry.get('channel_name', '?'))} "
                        f"in **{entry.get('guild_name', '?')}** ({flag_text})"
                    )
                return await ctx.send_v2("Voice Presets", "\n".join(lines))

            if not preset_name:
                return await ctx.error("Provide a preset name.")

            if action == "save":
                current = get_current_voice_channel()
                if not current:
                    return await ctx.error("Connect through VC Manager before saving a preset.")
                if preset_name not in presets and len(presets) >= 100:
                    return await ctx.error("Preset limit (100) reached. Delete an unused preset first.")
                entry_payload = {
                    "guild_id": str(current.guild.id),
                    "guild_name": str(current.guild.name),
                    "channel_id": str(current.id),
                    "channel_name": str(current.name),
                    "muted": bool(is_muted),
                    "deafened": bool(is_deafened),
                    "streaming": bool(is_streaming),
                    "camera_on": bool(is_camera_on),
                }
                if not update_data(lambda d: d.setdefault("presets", {}).__setitem__(preset_name, entry_payload)):
                    return await ctx.error("Nighty could not save the preset.")
                try:
                    refresh_preset_items(select_name=preset_name)
                except (NameError, RuntimeError):
                    pass
                return await ctx.send_v2(
                    "Preset Saved",
                    f"Saved **{preset_name}** for {format_channel_name(current.name)} in **{current.guild.name}**.",
                )

            if action == "delete":
                if preset_name not in presets:
                    return await ctx.error(f"Preset `{preset_name}` does not exist.")
                update_data(lambda d: d.setdefault("presets", {}).pop(preset_name, None))
                try:
                    refresh_preset_items()
                except (NameError, RuntimeError):
                    pass
                return await ctx.send_v2("Preset Deleted", f"Removed preset **{preset_name}**.")

            if action == "load":
                entry = presets.get(preset_name)
                if not entry:
                    return await ctx.error(f"Preset `{preset_name}` does not exist.")
                if not ctx.interaction.response.is_done():
                    await ctx.interaction.response.defer(
                        thinking=True,
                        ephemeral=effective_private(ctx._ephemeral),
                    )
                old_state = (is_muted, is_deafened, is_streaming, is_camera_on)
                is_muted = bool(entry.get("muted", False))
                is_deafened = bool(entry.get("deafened", False))
                is_streaming = bool(entry.get("streaming", False))
                is_camera_on = bool(entry.get("camera_on", False))
                ok = await connect(entry["guild_id"], entry["channel_id"])
                if not ok:
                    is_muted, is_deafened, is_streaming, is_camera_on = old_state
                    return await ctx.error(f"Could not connect to preset **{preset_name}**.")
                update_data(lambda d: d["settings"].update({"muted": is_muted, "deafened": is_deafened, "streaming": is_streaming, "camera_on": is_camera_on}))
                if is_streaming:
                    schedule_primary_stream_start(entry["guild_id"], entry["channel_id"])
                await sync_voice_state(update_ui=True)
                if is_mirror_controls:
                    await sync_managed_voice_controls(
                        mute=is_muted,
                        deaf=is_deafened,
                        stream=is_streaming,
                        video=is_camera_on,
                    )
                await ctx.send_v2(
                    "Preset Loaded",
                    f"Loaded **{preset_name}** ({format_channel_name(entry.get('channel_name', '?'))}).",
                )

        if app_commands_api is not None and hasattr(slash_vc_preset, "autocomplete"):
            try:
                @slash_vc_preset.autocomplete("name")
                async def slash_vc_preset_autocomplete(interaction, current: str):
                    caller_id = getattr(getattr(interaction, "user", None), "id", None)
                    owner_id = getattr(getattr(bot, "user", None), "id", None)
                    if not caller_id or not owner_id or str(caller_id) != str(owner_id):
                        return []
                    query = str(current or "").strip().casefold()
                    presets = load_data().get("presets", {})
                    return [
                        app_commands_api.Choice(name=p_name[:100], value=p_name)
                        for p_name in presets.keys()
                        if not query or query in p_name.casefold()
                    ][:25]
            except Exception:
                pass

        @vc_group.command(
            name="watch",
            description="Track Discord user IDs and get notified when they join voice",
            describe={
                "action": "List, add, remove, or join the last sighted watched user",
                "user_id": "Numeric Discord user ID (for add or remove)"
            }
        )
        async def slash_vc_watch(
            ctx,
            action: Literal["list", "add", "remove", "join"] = "list",
            user_id: str = "",
        ):
            if not await slash_owner_only(ctx):
                return
            if action == "list":
                if not watchlist_ids:
                    return await ctx.send_v2("Watchlist", "No users on your watchlist. Run `/vc watch add <user_id>`.")
                lines = [f"- `{uid}`" for uid in sorted(watchlist_ids)]
                if last_watchlist_sighting:
                    lines.append(
                        f"\n**Last sighted:** {last_watchlist_sighting['name']} in "
                        f"{format_channel_name(last_watchlist_sighting['channel_name'])} (**{last_watchlist_sighting['guild_name']}**)"
                    )
                return await ctx.send_v2("Watchlist", "\n".join(lines))

            if action == "join":
                if not last_watchlist_sighting:
                    return await ctx.error("No watched user has been sighted yet.")
                target = dict(last_watchlist_sighting)
                if await connect(target["guild_id"], target["channel_id"]):
                    await sync_voice_state(update_ui=True)
                    return await ctx.send_v2(
                        "Watchlist Join",
                        f"Joining **{target['name']}** in {format_channel_name(target['channel_name'])}.",
                    )
                return await ctx.error(f"Could not join {format_channel_name(target['channel_name'])}.")

            uid = re.sub(r"\D", "", str(user_id or ""))
            if not uid or not (17 <= len(uid) <= 20):
                return await ctx.error("Provide a valid Discord user ID (17-20 digits).")

            if action == "add":
                if uid not in watchlist_ids and len(watchlist_ids) >= 100:
                    return await ctx.error("Watchlist limit (100) reached. Remove an entry first.")
                watchlist_ids.add(uid)
                update_data(lambda d: d.__setitem__("watchlist", sorted(watchlist_ids)))
                update_watchlist_sniper_ui()
                return await ctx.send_v2("Watchlist", f"Added `{uid}` to your watchlist.")

            if action == "remove":
                if uid not in watchlist_ids:
                    return await ctx.error(f"`{uid}` is not on your watchlist.")
                watchlist_ids.discard(uid)
                update_data(lambda d: d.__setitem__("watchlist", sorted(watchlist_ids)))
                update_watchlist_sniper_ui()
                return await ctx.send_v2("Watchlist", f"Removed `{uid}` from your watchlist.")

        @vc_group.command(
            name="snipe",
            description="Auto-join a full voice channel the instant a slot opens, or pass 'off'",
            describe={"channel": "Voice channel ID or name, or 'off' to cancel"}
        )
        async def slash_vc_snipe(ctx, channel: str = "off"):
            nonlocal sniper_target
            if not await slash_owner_only(ctx):
                return
            raw = str(channel or "").strip()
            if raw.lower() in ("", "off", "cancel", "stop", "none"):
                if not sniper_target:
                    return await ctx.send_v2("Channel Sniper", "No active channel snipe.")
                old_name = sniper_target["channel_name"]
                sniper_target = None
                update_watchlist_sniper_ui()
                return await ctx.send_v2("Channel Sniper", f"Cancelled snipe on {format_channel_name(old_name)}.")

            target = find_voice_channel(raw, getattr(ctx.interaction, "guild", None))
            if not target or not getattr(target, "guild", None):
                return await ctx.error(f"Could not find voice channel `{raw}`.")
            limit = int(getattr(target, "user_limit", 0) or 0)
            members_now = len(get_channel_participant_entries(target)[0])
            if limit == 0 or members_now < limit:
                if await connect(target.guild.id, target.id):
                    await sync_voice_state(update_ui=True)
                    return await ctx.send_v2(
                        "Slot Already Open",
                        f"Joined {format_channel_name(target.name)} ({members_now}/{limit or '∞'}) right away.",
                    )
                return await ctx.error("Discord rejected the voice join request.")

            sniper_target = {
                "guild_id": str(target.guild.id),
                "channel_id": str(target.id),
                "channel_name": str(target.name),
            }
            update_watchlist_sniper_ui()
            await ctx.send_v2(
                "Channel Sniper Armed",
                f"Watching {format_channel_name(target.name)} ({members_now}/{limit}) in **{target.guild.name}**. Joining the instant a slot opens.",
            )

        if app_commands_api is not None and hasattr(slash_vc_snipe, "autocomplete"):
            try:
                @slash_vc_snipe.autocomplete("channel")
                async def slash_vc_snipe_autocomplete(interaction, current: str):
                    caller_id = getattr(getattr(interaction, "user", None), "id", None)
                    owner_id = getattr(getattr(bot, "user", None), "id", None)
                    if not caller_id or not owner_id or str(caller_id) != str(owner_id):
                        return []
                    query = str(current or "").strip().casefold()
                    choices = []
                    if not query or query in "off":
                        choices.append(app_commands_api.Choice(name="Cancel active snipe (off)", value="off"))
                    for guild in list(getattr(bot, "guilds", [])):
                        g_name = str(getattr(guild, "name", "Server"))
                        for ch in list(getattr(guild, "voice_channels", [])):
                            c_name = str(getattr(ch, "name", "Voice"))
                            c_id = str(getattr(ch, "id", ""))
                            if query and query not in f"{c_name} {g_name} {c_id}".casefold():
                                continue
                            count = len(get_channel_participant_entries(ch)[0])
                            limit = int(getattr(ch, "user_limit", 0) or 0)
                            cap = str(limit) if limit > 0 else "∞"
                            tag = " [FULL]" if limit > 0 and count >= limit else ""
                            label = f"#{c_name} ({count}/{cap}){tag} - {g_name}"[:100]
                            choices.append(app_commands_api.Choice(name=label, value=c_id))
                            if len(choices) >= 25:
                                return choices
                    return choices
            except Exception:
                pass

        @vc_group.command(name="analytics", description="Show top servers, channels, peak hours, and top shared-VC friends")
        async def slash_vc_analytics(ctx):
            if not await slash_owner_only(ctx):
                return
            stats = compute_voice_analytics()
            servers = "\n".join(
                f"- **{item['label']}**: {format_duration(item['seconds'])}"
                for item in stats["top_servers"]
            ) or "No data yet."
            channels = "\n".join(
                f"- {item['label']}: {format_duration(item['seconds'])}"
                for item in stats["top_channels"]
            ) or "No data yet."
            friends = "\n".join(
                f"- **{item['label']}**: {format_duration(item['seconds'])}"
                for item in stats["top_friends"]
            ) or "No shared sessions yet."
            await ctx.send_v2(
                "Voice Analytics",
                f"**Total:** {format_duration(stats['total_seconds'])} across **{stats['session_count']}** sessions · **Peak Hour:** `{stats['peak_hour_label']}`\n\n"
                f"**Top Servers**\n{servers}\n\n"
                f"**Top Channels**\n{channels}\n\n"
                f"**Top Shared-VC Friends**\n{friends}",
            )

        @vc_group.command(
            name="sound",
            description="Play a server soundboard sound in your current voice channel",
            describe={"sound": "Sound name or sound ID from the current server's soundboard"},
        )
        async def slash_vc_sound(ctx, sound: str):
            nonlocal soundboard_cache, soundboard_guild_id
            if not await slash_owner_only(ctx):
                return
            cur = get_current_voice_channel()
            if not cur or not getattr(cur, "guild", None):
                return await ctx.send_v2("Soundboard", "Join a voice channel through VC Manager first.")
            gid = str(cur.guild.id)
            if soundboard_guild_id != gid or not soundboard_cache:
                ok_f, items, err_f = await fetch_guild_soundboard_sounds(gid)
                if ok_f:
                    soundboard_cache = items
                    soundboard_guild_id = gid
                elif not is_valid_snowflake(sound):
                    return await ctx.send_v2("Soundboard", err_f or "Could not load soundboard sounds.")
            raw = str(sound or "").strip()
            match_item = None
            if is_valid_snowflake(raw):
                match_item = next((i for i in soundboard_cache if i["id"] == raw), {"id": raw, "name": raw, "guild_id": gid})
            else:
                q_low = raw.casefold()
                match_item = next((i for i in soundboard_cache if i["name"].casefold() == q_low), None)
                if not match_item:
                    match_item = next((i for i in soundboard_cache if q_low in i["name"].casefold()), None)
            safe_raw = re.sub(r"[\r\n`*_~|<>]+", " ", raw).replace("@", "@\u200b").strip()[:64]
            if not match_item:
                return await ctx.send_v2("Soundboard", f"No sound matching `{safe_raw}` found in this server.")
            ok_p, err_p = await play_soundboard_sound(cur, match_item["id"], match_item.get("guild_id"))
            if ok_p:
                safe_snd = re.sub(r"[\r\n`*_~|<>]+", " ", str(match_item["name"])).replace("@", "@\u200b").strip()[:64]
                await ctx.send_v2("Soundboard", f"Played **{safe_snd}** in {format_channel_name(cur.name)}.")
            else:
                await ctx.send_v2("Soundboard", err_p or "Failed to play sound.")

        @vc_group.command(name="help", description="Show all VC Manager slash commands")
        async def slash_vc_help(ctx):
            if not await slash_owner_only(ctx):
                return
            command_list = (
                "`/vc join`: Join by channel ID or name (with autocomplete)\n"
                "`/vc load`: Join with all voice controls enabled\n"
                "`/vc leave`: Disconnect the managed session\n"
                "`/vc mute state:<enable|disable>`: Set microphone mute\n"
                "`/vc deafen state:<enable|disable>`: Set audio deafen\n"
                "`/vc stream state:<enable|disable>`: Set screen share\n"
                "`/vc camera state:<enable|disable>`: Set camera state\n"
                "`/vc alts action:<status|join_all|leave_all|reconnect_all|check_all>`: Manage & check alt accounts\n"
                "`/vc lock state:<enable|disable>`: Snap back if dragged out of channel\n"
                "`/vc follow user_id:<id|off>`: Follow a user between voice channels\n"
                "`/vc watch action:<list|add|remove|join>`: Track users entering voice\n"
                "`/vc snipe channel:<channel|off>`: Auto-join a full channel when a slot opens\n"
                "`/vc timer minutes:<0-120>`: Set or clear disconnect timer\n"
                "`/vc preset action:<list|save|load|delete>`: Manage quick voice presets\n"
                "`/vc list`: List channel participants\n"
                "`/vc history page:<number>`: Browse saved sessions with buttons\n"
                "`/vc status`: Show connection details\n"
                "`/vc stats`: Show tracked voice usage statistics\n"
                "`/vc analytics`: Top servers, channels, peak hours, and VC friends\n"
                "`/vc sound <name|id>`: Play a server soundboard sound in your current VC\n"
                "`/vc settings`: View or update response settings"
            )
            await ctx.send_v2(
                "VC Manager Commands",
                command_list.replace("`/vc ", f"`/{vc_group.name} "),
            )

    # ==================== UI CONSTRUCTION (NIGHTYKIT) ====================

    tab = Tab(name="VC Manager", icon="users", gap=4)

    # Real Nighty containers and cards so every surface inherits Nighty's active theme.
    main_cols = tab.create_container(type="columns", width="full", height="auto", gap=4)

    # Left column: Connection + Participants
    left_col = main_cols.create_container(type="rows", width="auto", height="auto", gap=4)
    conn_card = left_col.create_card(width="auto", height="auto", gap=2, disallow_shrink=True)
    parts_card = left_col.create_card(width="auto", height="auto", gap=2, disallow_shrink=True)

    # Right column: Status row (2 even cards) + Voice Controls + Automation
    right_col = main_cols.create_container(type="rows", width="full", height="auto", gap=4)
    status_row = right_col.create_container(type="columns", width="full", height="auto", gap=4)
    vstatus_card = status_row.create_card(width="auto", height="auto", gap=2, disallow_shrink=True)
    cstatus_card = status_row.create_card(width="full", height="auto", gap=2)
    controls_card = right_col.create_card(width="full", height="auto", gap=2, disallow_shrink=True)
    auto_card = right_col.create_card(width="full", height="auto", gap=2, disallow_shrink=True)

    # Multi-account section: Setup row (2 even cards) + Managed Accounts table
    multi_cols = tab.create_container(type="rows", width="full", height="auto", gap=4)
    multi_setup_row = multi_cols.create_container(type="columns", width="full", height="auto", gap=4)
    tok_add_card = multi_setup_row.create_card(width="full", height="auto", gap=2)
    tok_dest_card = multi_setup_row.create_card(width="full", height="auto", gap=2)
    tok_tbl_card = multi_cols.create_card(width="full", height="auto", gap=2)

    VIEW_KEYS = (
        "vc_conn",
        "vc_parts",
        "vc_vstatus",
        "vc_cstatus",
        "vc_ctrls",
        "vc_auto",
        "vc_tok_add",
        "vc_tok_dest",
        "vc_tok_tbl",
    )

    bulk_voice_state = {
        "mute": False,
        "deaf": False,
        "stream": False,
        "video": False,
    }
    dest_hint_text = ""

    # Shared transparent Shadow-DOM CSS matched to Nighty's native HeroUI controls.
    BASE_CSS = r"""
:host {
  --primary: #006FEE;
  --primary-hover: #005bc4;
  --primary-soft: rgba(0, 111, 238, 0.14);
  --danger: #9f2438;
  --danger-hover: #b82b42;
  --danger-soft: rgba(159, 36, 56, 0.22);
  --success: #16a34a;
  --success-hover: #15803d;
  --success-text: #4ade80;
  --warn: #d97706;
  --warn-text: #fbbf24;
  --text: var(--nk-text, #ECEDEE);
  --muted: #A1A1AA;
  --dim: #71717A;
  --line: rgba(255, 255, 255, 0.08);
  --line-strong: rgba(255, 255, 255, 0.14);
  --field-bg: rgba(255, 255, 255, 0.025);
  --surface-subtle: rgba(255, 255, 255, 0.032);
  --pop-bg: var(--nk-card-bg, #10141d);
  --pop-border: var(--nk-card-border, rgba(255, 255, 255, 0.12));
  --ease-out: cubic-bezier(0.23, 1, 0.32, 1);
  display: block;
  width: 100%;
  min-width: 0;
  overflow-x: hidden;
  color: var(--text);
  font-family: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  font-size: 13px;
  line-height: 1.45;
  box-sizing: border-box;
}
*, *::before, *::after { box-sizing: border-box; }
[hidden] { display: none !important; }
button, input, textarea { font: inherit; color: inherit; -webkit-tap-highlight-color: transparent; }
button, .sw-row, .dd-trigger, .prow { touch-action: manipulation; }

.stack { display: flex; flex-direction: column; gap: 11px; width: 100%; min-width: 0; }
.row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.row.nowrap { flex-wrap: nowrap; }
.row.stack-sm { flex-wrap: nowrap; }
.between { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }

.card-h { font-size: 15px; font-weight: 700; letter-spacing: -0.01em; margin: 0; display: flex; align-items: center; gap: 8px; }
.count-pill { font-size: 11.5px; font-weight: 600; color: var(--muted); font-variant-numeric: tabular-nums; }
.sub { font-size: 12px; color: var(--muted); }
.dim { font-size: 11.5px; color: var(--dim); }

.field { display: flex; flex-direction: column; gap: 5px; width: 100%; min-width: 0; }
.lbl { font-size: 12px; font-weight: 500; color: var(--muted); display: flex; align-items: center; justify-content: space-between; gap: 8px; }
.inp, .txt {
  width: 100%; min-width: 0; min-height: 36px; padding: 0 11px; border-radius: 9px;
  background: var(--field-bg); border: 1px solid var(--line-strong); color: var(--text);
  font-size: 13px; outline: none;
  transition: border-color 150ms var(--ease-out), background 150ms var(--ease-out);
}
.inp::placeholder, .txt::placeholder { color: var(--dim); }
.inp:hover:not(:disabled), .txt:hover:not(:disabled) { border-color: rgba(255, 255, 255, 0.24); }
.inp:focus, .txt:focus { border-color: var(--primary); background: rgba(255, 255, 255, 0.04); }
.inp:disabled, .txt:disabled { opacity: 0.45; cursor: not-allowed; }
.txt { min-height: 98px; max-height: 118px; padding: 9px 11px; resize: none; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; }

.btn {
  display: inline-flex; align-items: center; justify-content: center; gap: 6px;
  min-height: 34px; padding: 0 13px; border-radius: 9px;
  border: 1px solid var(--line-strong); background: transparent; color: var(--text);
  font-size: 12.5px; font-weight: 600; cursor: pointer; white-space: nowrap;
  transition: background 140ms var(--ease-out), border-color 140ms var(--ease-out), transform 120ms var(--ease-out), opacity 140ms var(--ease-out);
}
.btn:hover:not(:disabled) { background: rgba(255, 255, 255, 0.065); border-color: rgba(255, 255, 255, 0.24); }
.btn:active:not(:disabled) { transform: scale(0.97); }
.btn:disabled { opacity: 0.42; cursor: not-allowed; }
.btn.primary { background: var(--primary); border-color: transparent; color: #fff; }
.btn.primary:hover:not(:disabled) { background: var(--primary-hover); }
.btn.danger { background: var(--danger); border-color: transparent; color: #fff; }
.btn.danger:hover:not(:disabled) { background: var(--danger-hover); }
.btn.danger-soft { background: var(--danger-soft); border-color: rgba(184, 43, 66, 0.42); color: #fca5a5; }
.btn.danger-soft:hover:not(:disabled) { background: rgba(184, 43, 66, 0.34); }
.btn.success { background: var(--success); border-color: transparent; color: #fff; }
.btn.success:hover:not(:disabled) { background: var(--success-hover); }
.btn.sm { min-height: 29px; padding: 0 10px; font-size: 12px; border-radius: 8px; }

/* Theme-Synced Custom Dropdown */
.dd-trigger {
  width: 100%; min-height: 36px; padding: 0 10px; border-radius: 9px;
  background: var(--field-bg); border: 1px solid var(--line-strong); color: var(--text);
  display: flex; align-items: center; justify-content: space-between; gap: 8px;
  cursor: pointer; text-align: left; font-size: 13px;
  transition: border-color 150ms var(--ease-out), background 150ms var(--ease-out);
}
.dd-trigger:hover:not(:disabled) { border-color: rgba(255, 255, 255, 0.24); background: rgba(255, 255, 255, 0.04); }
.dd-trigger.open { border-color: var(--primary); }
.dd-trigger:disabled { opacity: 0.45; cursor: not-allowed; }
.dd-val { display: flex; align-items: center; gap: 8px; min-width: 0; flex: 1 1 auto; }
.dd-val-txt { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.dd-val-txt.ph { color: var(--dim); }
.dd-chev { width: 14px; height: 14px; flex: 0 0 auto; opacity: 0.65; transition: transform 160ms var(--ease-out); }
.dd-trigger.open .dd-chev { transform: rotate(180deg); opacity: 1; }
.dd-ico {
  width: 20px; height: 20px; border-radius: 6px; object-fit: cover; flex: 0 0 auto;
  background: rgba(255, 255, 255, 0.08); display: inline-flex; align-items: center; justify-content: center;
  font-size: 10px; font-weight: 700; color: var(--text);
}
.dd-ico.round { border-radius: 50%; }
.dd-dot { width: 8px; height: 8px; border-radius: 50%; flex: 0 0 auto; }

@keyframes ddIn {
  from { opacity: 0.92; transform: translateY(-3px); }
  to { opacity: 1; transform: none; }
}
.dd-panel {
  position: fixed; inset: auto; margin: 0; padding: 0; z-index: 2147482500; min-width: 180px; max-width: calc(100vw - 16px); border-radius: 10px;
  background: var(--pop-bg); border: 1px solid var(--pop-border); color: var(--text);
  box-shadow: 0 14px 36px rgba(0, 0, 0, 0.62); backdrop-filter: blur(12px);
  display: flex; flex-direction: column; overflow: hidden;
  animation: ddIn 130ms var(--ease-out);
}
.dd-search-wrap { padding: 7px 7px 6px; border-bottom: 1px solid var(--line); }
.dd-search {
  width: 100%; height: 30px; padding: 0 9px; border-radius: 7px;
  background: rgba(255, 255, 255, 0.04); border: 1px solid var(--line-strong);
  color: var(--text); font-size: 12px; outline: none;
}
.dd-search:focus { border-color: var(--primary); }
.dd-list { max-height: 230px; overflow-y: auto; padding: 5px; display: flex; flex-direction: column; gap: 2px; }
.dd-list::-webkit-scrollbar { width: 6px; }
.dd-list::-webkit-scrollbar-thumb { background: rgba(255,255,255,0.14); border-radius: 99px; }
.dd-opt {
  width: 100%; border: 0; background: transparent; color: var(--text); border-radius: 7px;
  padding: 7px 8px; display: flex; align-items: center; gap: 8px; text-align: left;
  font-size: 12.5px; cursor: pointer; transition: background 110ms var(--ease-out);
}
.dd-opt:hover, .dd-opt.hi { background: rgba(255, 255, 255, 0.075); }
.dd-opt.sel { background: var(--primary-soft); color: #fff; font-weight: 600; }
.dd-opt-txt { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; flex: 1 1 auto; }
.dd-opt-meta { font-size: 11px; color: var(--dim); flex: 0 0 auto; font-variant-numeric: tabular-nums; }
.dd-empty { padding: 14px 10px; text-align: center; font-size: 12px; color: var(--dim); }

/* Native Nighty HeroUI Switch */
.sw-row {
  display: flex; align-items: center; gap: 11px; padding: 5px 0;
  cursor: pointer; user-select: none; min-width: 0;
  transition: opacity 140ms var(--ease-out);
}
.sw-row.disabled { opacity: 0.45; cursor: not-allowed; }
.sw-track {
  width: 42px; height: 24px; border-radius: 999px; background: #3f3f46;
  position: relative; flex: 0 0 auto; transition: background 170ms var(--ease-out);
}
.sw-track::after {
  content: ""; position: absolute; top: 3px; left: 3px; width: 18px; height: 18px;
  border-radius: 50%; background: #fff; box-shadow: 0 1px 2px rgba(0,0,0,0.35);
  transition: transform 170ms var(--ease-out);
}
.sw-track.on { background: var(--primary); }
.sw-track.on::after { transform: translateX(18px); }
.sw-lbl { font-size: 13px; color: var(--text); font-weight: 450; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.sw-row:hover:not(.disabled) .sw-lbl { color: #fff; }

/* Clean Underline Tabs */
.tabs { display: flex; align-items: center; gap: 18px; border-bottom: 1px solid var(--line); overflow-x: auto; -webkit-overflow-scrolling: touch; scrollbar-width: none; }
.tabs::-webkit-scrollbar { display: none; }
.tab-btn {
  padding: 5px 0 8px; border: 0; border-bottom: 2px solid transparent; margin-bottom: -1px;
  background: transparent; color: var(--muted); font-size: 12.5px; font-weight: 600; flex: 0 0 auto;
  cursor: pointer; white-space: nowrap; transition: color 140ms var(--ease-out), border-color 140ms var(--ease-out);
}
.tab-btn:hover { color: var(--text); }
.tab-btn.active { color: var(--text); border-bottom-color: var(--primary); }

/* Pager */
.pager {
  display: inline-flex; align-items: center; gap: 6px; padding: 2px 4px;
  border-radius: 8px; background: var(--surface-subtle); border: 1px solid var(--line);
  font-size: 11.5px; font-family: ui-monospace, SFMono-Regular, monospace; color: var(--muted);
}
.pager button {
  width: 24px; height: 24px; border: 0; border-radius: 6px; background: transparent;
  color: var(--text); cursor: pointer; display: grid; place-items: center; font-size: 13px;
}
.pager button:hover:not(:disabled) { background: rgba(255,255,255,0.09); }
.pager button:disabled { opacity: 0.35; cursor: not-allowed; }

@media (max-width: 640px) {
  .inp, .txt, .dd-search { font-size: 16px !important; }
  .btn { min-height: 38px; }
  .btn.sm { min-height: 34px; }
  .dd-trigger { min-height: 40px; }
  .dd-list { max-height: min(50vh, 240px); }
  .row.stack-sm { flex-wrap: wrap; }
  .row.stack-sm > * { flex: 1 1 100% !important; width: 100% !important; }
  .tabs { gap: 14px; }
}
@media (hover: none) {
  .btn:hover:not(:disabled) { background: transparent; border-color: var(--line-strong); }
  .btn.primary:hover:not(:disabled) { background: var(--primary); border-color: transparent; }
  .btn.danger:hover:not(:disabled) { background: var(--danger); border-color: transparent; }
  .btn.danger-soft:hover:not(:disabled) { background: var(--danger-soft); border-color: rgba(184, 43, 66, 0.42); }
  .btn.success:hover:not(:disabled) { background: var(--success); border-color: transparent; }
}
"""

    SHARED_JS_HELPERS = r"""
const fmtDur = sec => {
  sec = Math.max(0, Math.floor(Number(sec) || 0));
  const h = Math.floor(sec / 3600), m = Math.floor((sec % 3600) / 60), s = sec % 60;
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
};
const copyText = (text, btn, doneLbl) => {
  if (!text) return;
  const ok = () => {
    if (!btn) return;
    const prev = btn.textContent;
    btn.textContent = doneLbl || 'Copied';
    setTimeout(() => { btn.textContent = prev; }, 1100);
  };
  if (navigator.clipboard && window.isSecureContext) {
    navigator.clipboard.writeText(String(text)).then(ok).catch(() => window.prompt('Copy:', String(text)));
  } else {
    window.prompt('Copy:', String(text));
  }
};

const makeIconEl = (item, round) => {
  if (item.dot) {
    const d = document.createElement('span');
    d.className = 'dd-dot';
    d.style.background = item.dot;
    return d;
  }
  if (item.icon_url) {
    const img = document.createElement('img');
    img.className = 'dd-ico' + (round ? ' round' : '');
    img.src = item.icon_url;
    img.alt = '';
    return img;
  }
  if (item.show_fallback_icon) {
    const fb = document.createElement('span');
    fb.className = 'dd-ico' + (round ? ' round' : '');
    fb.textContent = (item.title || '?').trim().charAt(0).toUpperCase() || '?';
    return fb;
  }
  return null;
};

const createDropdown = (mountEl, opts) => {
  const cfg = Object.assign({ placeholder: 'Select...', searchable: false, roundIcon: false, onChange: null }, opts || {});
  let items = [], value = '', disabled = false, panel = null, hiIdx = -1;

  const btn = document.createElement('button');
  btn.type = 'button';
  btn.className = 'dd-trigger';
  const valWrap = document.createElement('span');
  valWrap.className = 'dd-val';
  const chev = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  chev.setAttribute('viewBox', '0 0 20 20');
  chev.setAttribute('fill', 'currentColor');
  chev.classList.add('dd-chev');
  const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
  path.setAttribute('fill-rule', 'evenodd');
  path.setAttribute('d', 'M5.23 7.21a.75.75 0 011.06.02L10 11.168l3.71-3.938a.75.75 0 111.08 1.04l-4.25 4.5a.75.75 0 01-1.08 0l-4.25-4.5a.75.75 0 01.02-1.06z');
  path.setAttribute('clip-rule', 'evenodd');
  chev.appendChild(path);
  btn.append(valWrap, chev);
  mountEl.innerHTML = '';
  mountEl.appendChild(btn);

  const renderTrigger = () => {
    btn.disabled = disabled;
    valWrap.innerHTML = '';
    const cur = items.find(i => String(i.id) === String(value));
    if (cur && String(cur.id) !== '') {
      const ico = makeIconEl(cur, cfg.roundIcon);
      if (ico) valWrap.appendChild(ico);
      const t = document.createElement('span');
      t.className = 'dd-val-txt';
      t.textContent = cur.title;
      valWrap.appendChild(t);
    } else {
      const t = document.createElement('span');
      t.className = 'dd-val-txt ph';
      t.textContent = (cur && cur.title) || cfg.placeholder;
      valWrap.appendChild(t);
    }
  };

  const close = () => {
    if (!panel) return;
    panel.remove();
    panel = null;
    hiIdx = -1;
    btn.classList.remove('open');
  };

  if (window.NK && window.NK.closers) window.NK.closers.add(close);
  let lastW = window.innerWidth;
  const onDocClick = () => close();
  const onKey = e => { if (e.key === 'Escape') close(); };
  const onScroll = e => { if (panel && ((e.composedPath && e.composedPath().includes(panel)) || (e.target && panel.contains(e.target)))) return; close(); };
  const onResize = () => {
    const w = window.innerWidth;
    if (w === lastW) return;
    lastW = w;
    close();
  };
  document.addEventListener('click', onDocClick);
  window.addEventListener('keydown', onKey);
  window.addEventListener('scroll', onScroll, true);
  window.addEventListener('resize', onResize);
  nk.cleanup(() => {
    if (window.NK && window.NK.closers) window.NK.closers.delete(close);
    document.removeEventListener('click', onDocClick);
    window.removeEventListener('keydown', onKey);
    window.removeEventListener('scroll', onScroll, true);
    window.removeEventListener('resize', onResize);
    close();
  });

  const open = () => {
    if (disabled) return;
    if (panel) { close(); return; }
    if (window.NK && window.NK.closeAllMenus) window.NK.closeAllMenus(close);

    panel = document.createElement('div');
    panel.className = 'dd-panel';
    panel.setAttribute('popover', 'manual');
    panel.onclick = e => e.stopPropagation();

    let query = '';
    const listEl = document.createElement('div');
    listEl.className = 'dd-list';

    const drawOptions = () => {
      listEl.innerHTML = '';
      const q = query.trim().toLowerCase();
      const filtered = q ? items.filter(i => (i.title || '').toLowerCase().includes(q) || String(i.id).includes(q)) : items;
      if (!filtered.length) {
        const emp = document.createElement('div');
        emp.className = 'dd-empty';
        emp.textContent = 'No matches';
        listEl.appendChild(emp);
        return;
      }
      filtered.forEach((item, idx) => {
        const opt = document.createElement('button');
        opt.type = 'button';
        opt.className = 'dd-opt' + (String(item.id) === String(value) ? ' sel' : '') + (idx === hiIdx ? ' hi' : '');
        const ico = makeIconEl(item, cfg.roundIcon);
        if (ico) opt.appendChild(ico);
        const txt = document.createElement('span');
        txt.className = 'dd-opt-txt';
        txt.textContent = item.title;
        opt.appendChild(txt);
        if (item.meta) {
          const mt = document.createElement('span');
          mt.className = 'dd-opt-meta';
          mt.textContent = item.meta;
          opt.appendChild(mt);
        }
        opt.onclick = () => {
          const nextVal = String(item.id);
          const changed = nextVal !== String(value);
          value = nextVal;
          renderTrigger();
          close();
          if (changed && typeof cfg.onChange === 'function') cfg.onChange(value);
        };
        listEl.appendChild(opt);
      });
    };

    if (cfg.searchable) {
      const sw = document.createElement('div');
      sw.className = 'dd-search-wrap';
      const si = document.createElement('input');
      si.type = 'text';
      si.className = 'dd-search';
      si.placeholder = 'Search...';
      si.oninput = e => { query = e.target.value || ''; hiIdx = -1; drawOptions(); };
      si.onkeydown = e => {
        const btns = listEl.querySelectorAll('.dd-opt');
        if (e.key === 'ArrowDown' && btns.length) {
          e.preventDefault(); hiIdx = (hiIdx + 1) % btns.length; drawOptions();
          const cur = listEl.querySelectorAll('.dd-opt')[hiIdx]; if (cur) cur.scrollIntoView({ block: 'nearest' });
        } else if (e.key === 'ArrowUp' && btns.length) {
          e.preventDefault(); hiIdx = (hiIdx - 1 + btns.length) % btns.length; drawOptions();
          const cur = listEl.querySelectorAll('.dd-opt')[hiIdx]; if (cur) cur.scrollIntoView({ block: 'nearest' });
        } else if (e.key === 'Enter' && btns.length) {
          e.preventDefault(); (btns[hiIdx >= 0 ? hiIdx : 0]).click();
        }
      };
      sw.appendChild(si);
      panel.appendChild(sw);
      if (!window.matchMedia || !window.matchMedia('(hover: none)').matches) {
        setTimeout(() => { try { si.focus(); } catch (e) {} }, 10);
      }
    }

    drawOptions();
    panel.appendChild(listEl);
    nk.root.appendChild(panel);
    try { if (panel.showPopover) panel.showPopover(); } catch (e) {}
    btn.classList.add('open');

    const r = btn.getBoundingClientRect();
    panel.style.width = Math.max(r.width, 190) + 'px';
    const pr = panel.getBoundingClientRect();
    const flipUp = (window.innerHeight - r.bottom) < pr.height + 12 && r.top > pr.height + 12;
    const top = flipUp ? Math.max(8, r.top - pr.height - 5) : Math.min(window.innerHeight - pr.height - 8, r.bottom + 5);
    const left = Math.max(8, Math.min(window.innerWidth - pr.width - 8, r.left));
    panel.style.top = Math.round(top) + 'px';
    panel.style.left = Math.round(left) + 'px';
  };

  btn.onclick = e => { e.stopPropagation(); open(); };
  renderTrigger();

  return {
    setItems(nextItems, nextVal) {
      items = Array.isArray(nextItems) ? nextItems : [];
      if (nextVal !== undefined) value = nextVal == null ? '' : String(nextVal);
      renderTrigger();
    },
    setValue(nextVal) { value = nextVal == null ? '' : String(nextVal); renderTrigger(); },
    getValue() { return value; },
    setDisabled(d) { disabled = !!d; if (disabled) close(); renderTrigger(); },
  };
};
"""

    # ---- Card 1: Connection (locked width 364px on desktop, full width on mobile) ----
    CONN_CSS = BASE_CSS + r"""
:host { width: 364px; min-width: 364px; max-width: 364px; }
.conn-wrap { min-height: 288px; width: 364px; max-width: 364px; justify-content: space-between; overflow-x: hidden; }
@media (max-width: 1080px) {
  :host, .conn-wrap { width: 316px; min-width: 316px; max-width: 316px; }
}
@media (max-width: 900px) {
  :host, .conn-wrap { width: 100%; min-width: 0; max-width: 100%; min-height: auto; }
}
@media (max-width: 520px) {
  .conn-wrap .row.nowrap { flex-wrap: wrap; }
  .conn-wrap .row.nowrap .btn { flex: 1 1 auto; }
}
"""
    CONN_HTML = r"""
<div class="stack conn-wrap">
  <div class="between">
    <h3 class="card-h">VC Manager <span class="count-pill" id="c-ver">v5.3.3</span></h3>
    <button type="button" class="btn sm" id="c-ref">Refresh</button>
  </div>
  <div class="field">
    <div class="lbl"><span>Select Server</span><span class="dim" id="c-scnt"></span></div>
    <div id="c-srv-dd"></div>
  </div>
  <div class="field">
    <div class="lbl"><span>Select Voice Channel</span><span class="dim" id="c-ccnt"></span></div>
    <div id="c-ch-dd"></div>
  </div>
  <div class="field">
    <span class="lbl">Channel ID or URL</span>
    <input type="text" class="inp" id="c-dir" placeholder="Channel ID or discord.com/channels/..." />
  </div>
  <div class="row nowrap">
    <button type="button" class="btn primary" id="c-join" style="flex:1 1 auto;">Join Voice</button>
    <button type="button" class="btn" id="c-full" title="Join with Mute, Deafen, Stream, and Camera on">Load Full</button>
    <button type="button" class="btn danger" id="c-leave" disabled>Disconnect</button>
  </div>
</div>
"""
    CONN_JS = SHARED_JS_HELPERS + r"""
let S = null;
const srvDD = createDropdown(nk.$('#c-srv-dd'), {
  placeholder: 'Select a server',
  searchable: true,
  onChange: val => nk.call('select_server', val),
});
const chDD = createDropdown(nk.$('#c-ch-dd'), {
  placeholder: 'Select a server first',
  searchable: false,
  onChange: val => nk.call('select_channel', val),
});

const apply = st => {
  if (!st) return;
  S = st;
  nk.$('#c-ver').textContent = 'v' + (S.version || '5.3.3');
  nk.$('#c-join').disabled = !!S.connected;
  nk.$('#c-leave').disabled = !S.connected;

  const srvs = Array.isArray(S.servers) ? S.servers : [];
  nk.$('#c-scnt').textContent = `${srvs.length} servers`;
  srvDD.setItems(srvs.map(g => ({ id: g.id, title: g.title, icon_url: g.icon_url || '', show_fallback_icon: true })), S.selected_server_id || '');

  const chs = Array.isArray(S.channels) ? S.channels : [];
  nk.$('#c-ccnt').textContent = S.selected_server_id ? `${chs.length} channels` : '';
  chDD.setDisabled(!S.selected_server_id || !chs.length);
  chDD.setItems(
    chs.map(c => ({
      id: c.id,
      title: '#' + c.name,
      meta: `${c.count}/${c.limit > 0 ? c.limit : '\u221e'}${c.limit > 0 && c.count >= c.limit ? ' FULL' : ''}`,
    })),
    S.selected_channel_id || ''
  );
};

nk.$('#c-ref').onclick = () => nk.call('refresh_servers');
nk.$('#c-dir').onkeydown = e => { if (e.key === 'Enter') { e.preventDefault(); nk.$('#c-join').click(); } };
nk.$('#c-join').onclick = () => nk.call('join_voice', { direct: nk.$('#c-dir').value, channel_id: chDD.getValue(), guild_id: srvDD.getValue() });
nk.$('#c-full').onclick = () => nk.call('load_full', { direct: nk.$('#c-dir').value, channel_id: chDD.getValue(), guild_id: srvDD.getValue() });
nk.$('#c-leave').onclick = () => nk.call('leave_voice');
nk.on(m => { if (m && m.type === 'state') apply(m.data); });
if (window.NK && NK.ensureState) NK.ensureState(nk.key, apply); else nk.call('get_state').then(s => { if (s) apply(s); });
"""

    # ---- Card 2: Channel Participants (locked width 364px on desktop, full width on mobile) ----
    PARTS_CSS = BASE_CSS + r"""
:host { width: 364px; min-width: 364px; max-width: 364px; }
.parts-wrap { height: 312px; width: 364px; max-width: 364px; overflow: hidden; }
@media (max-width: 1080px) {
  :host, .parts-wrap { width: 316px; min-width: 316px; max-width: 316px; }
}
@media (max-width: 900px) {
  :host, .parts-wrap { width: 100%; min-width: 0; max-width: 100%; height: auto; min-height: 220px; }
}
.plist {
  display: flex; flex-direction: column; flex: 1 1 auto; min-height: 0; width: 100%; min-width: 0;
  border-radius: 9px; background: var(--surface-subtle); border: 1px solid var(--line); overflow: hidden;
}
.prow {
  position: relative; display: flex; align-items: center; justify-content: space-between; gap: 10px;
  width: 100%; max-width: 100%; min-width: 0;
  height: 55px; flex: 0 0 55px; padding: 0 11px; border-bottom: 1px solid var(--line); cursor: pointer;
  overflow: hidden; transition: background 130ms var(--ease-out);
}
.prow:last-child { border-bottom: 0; }
.prow:hover { background: rgba(255,255,255,0.045); }
.puser { display: flex; align-items: center; gap: 9px; min-width: 0; flex: 1 1 0; overflow: hidden; }
.pav { width: 32px; height: 32px; border-radius: 50%; object-fit: cover; background: rgba(255,255,255,0.06); flex: 0 0 auto; }
.pmeta { display: flex; flex-direction: column; min-width: 0; flex: 1 1 0; overflow: hidden; }
.pname { font-size: 13px; font-weight: 600; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.pid { font-size: 10.5px; color: var(--dim); font-family: ui-monospace, SFMono-Regular, monospace; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.pright { display: flex; align-items: center; flex: 0 0 auto; max-width: 146px; overflow: hidden; }
.pstate { font-size: 11px; font-weight: 600; color: var(--muted); text-align: right; max-width: 146px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; transition: opacity 120ms var(--ease-out); }
.pstate.act { color: var(--success-text); }
.pacts {
  position: absolute; right: 10px; top: 50%; transform: translateY(-50%);
  display: flex; align-items: center; gap: 5px;
  padding: 4px 0 4px 16px;
  background: linear-gradient(90deg, transparent 0%, var(--pop-bg) 24%);
  opacity: 0; pointer-events: none; transition: opacity 120ms var(--ease-out);
}
.pact {
  padding: 4px 8px; border-radius: 7px;
  border: 1px solid var(--line-strong); background: var(--pop-bg);
  font-size: 11px; font-weight: 600; cursor: pointer;
}
.prow:hover .pstate { opacity: 0; }
.prow:hover .pacts { opacity: 1; pointer-events: auto; }
.pact:hover { border-color: var(--primary); color: #60a5fa; }
.pempty { display: flex; align-items: center; justify-content: center; flex: 1 1 auto; color: var(--dim); font-size: 12.5px; text-align: center; padding: 16px; }
@media (max-width: 520px) {
  .pright, .pstate { max-width: 104px; }
}
@media (hover: none) {
  .prow:hover { background: transparent; }
  .prow:hover .pstate { opacity: 1; }
  .prow:hover .pacts { opacity: 0; pointer-events: none; }
}
"""
    PARTS_HTML = r"""
<div class="stack parts-wrap">
  <div class="between">
    <h3 class="card-h">Channel Participants <span class="count-pill" id="p-cnt">(0)</span></h3>
    <div class="pager">
      <button type="button" id="p-prev">&lsaquo;</button>
      <span id="p-pg">1 / 1</span>
      <button type="button" id="p-next">&rsaquo;</button>
    </div>
  </div>
  <input type="text" class="inp" id="p-q" placeholder="Search participants..." style="min-height:32px;font-size:12px;" />
  <div class="plist" id="p-rows"></div>
</div>
"""
    PARTS_JS = r"""
let S = null, page = 0, q = '';
const shortFlag = f => ({ 'Server Mute': 'S-Mute', 'Server Deaf': 'S-Deaf', 'Camera': 'Cam' }[f] || f);
const draw = () => {
  const host = nk.$('#p-rows');
  if (!host || !S) return;
  const all = Array.isArray(S.participants) ? S.participants : [];
  nk.$('#p-cnt').textContent = `(${all.length})`;
  const t = q.trim().toLowerCase();
  const list = t ? all.filter(p => (p.name || '').toLowerCase().includes(t) || (p.id || '').includes(t)) : all;
  const per = 4, pages = Math.max(1, Math.ceil(list.length / per));
  page = Math.min(Math.max(0, page), pages - 1);
  nk.$('#p-pg').textContent = `${page + 1} / ${pages}`;
  nk.$('#p-prev').disabled = page <= 0;
  nk.$('#p-next').disabled = page >= pages - 1;
  host.innerHTML = '';
  if (!list.length) {
    const e = document.createElement('div');
    e.className = 'pempty';
    e.textContent = S.connected ? (t ? 'No matches' : 'Channel is empty') : 'Join a channel to view participants';
    host.appendChild(e);
    return;
  }
  list.slice(page * per, (page + 1) * per).forEach(p => {
    const row = document.createElement('div');
    row.className = 'prow';
    row.onclick = () => nk.call('open_profile', p.id);
    const u = document.createElement('div'); u.className = 'puser';
    const av = document.createElement('img'); av.className = 'pav'; av.src = p.avatar_url || 'https://cdn.discordapp.com/embed/avatars/0.png'; av.alt = '';
    const m = document.createElement('div'); m.className = 'pmeta';
    const nm = document.createElement('span'); nm.className = 'pname'; nm.textContent = p.name || 'User';
    const id = document.createElement('span'); id.className = 'pid'; id.textContent = `ID: ${p.id}`;
    m.append(nm, id); u.append(av, m);

    const r = document.createElement('div'); r.className = 'pright';
    const st = document.createElement('span');
    const flags = Array.isArray(p.flags) ? p.flags : [];
    st.className = 'pstate' + (!flags.length ? ' act' : '');
    st.textContent = flags.length ? flags.map(shortFlag).join(' · ') : 'Active';
    st.title = flags.length ? flags.join(' | ') : 'Active';
    const acts = document.createElement('div'); acts.className = 'pacts';
    if (flags.includes('Stream')) {
      const chId = String(S.channel_id || '');
      const altsHere = (Array.isArray(S.accounts) ? S.accounts : []).filter(a => a.connected && String(a.channel_id || '') === chId && String(a.account_id || '') !== String(p.id || ''));
      const watchingAll = altsHere.length > 0 && altsHere.every(a => String(a.watching_id || '') === String(p.id || ''));
      const vb = document.createElement('button'); vb.type = 'button'; vb.className = 'pact';
      vb.textContent = watchingAll ? 'Stop' : 'View';
      vb.title = watchingAll ? 'Stop alts viewing stream' : 'Have connected alts view stream';
      vb.onclick = e => { e.stopPropagation(); nk.call('alts_view_stream', p.id); };
      acts.append(vb);
    }
    const fb = document.createElement('button'); fb.type = 'button'; fb.className = 'pact'; fb.textContent = 'Follow';
    fb.onclick = e => { e.stopPropagation(); nk.call('quick_follow', p.id); };
    const wb = document.createElement('button'); wb.type = 'button'; wb.className = 'pact'; wb.textContent = 'Watch';
    wb.onclick = e => { e.stopPropagation(); nk.call('watch_add', p.id); };
    acts.append(fb, wb);
    r.append(st, acts);
    row.append(u, r);
    host.appendChild(row);
  });
};
nk.$('#p-q').oninput = e => { q = e.target.value || ''; page = 0; draw(); };
nk.$('#p-prev').onclick = () => { page = Math.max(0, page - 1); draw(); };
nk.$('#p-next').onclick = () => { page += 1; draw(); };
nk.on(m => { if (m && m.type === 'state') { S = m.data; draw(); } });
const init = s => { if (s) { S = s; draw(); } }; if (window.NK && NK.ensureState) NK.ensureState(nk.key, init); else nk.call('get_state').then(init);
"""

    # ---- Card 3: Voice Status (locked width 256px on desktop, full width on mobile) ----
    VSTATUS_CSS = BASE_CSS + r"""
:host { width: 256px; min-width: 256px; max-width: 256px; }
.vs-wrap { min-height: 204px; width: 256px; max-width: 256px; justify-content: space-between; overflow-x: hidden; }
@media (max-width: 900px) {
  :host, .vs-wrap { width: 100%; min-width: 0; max-width: 100%; min-height: auto; }
  .kv strong { max-width: 100%; }
}
@media (max-width: 520px) {
  .vs-wrap .row.nowrap .btn { padding: 0 8px; }
}
.st-state { display: flex; align-items: center; gap: 8px; font-size: 13.5px; font-weight: 700; }
.dot { width: 8px; height: 8px; border-radius: 50%; background: var(--danger); flex: 0 0 auto; }
.dot.live { background: var(--success-text); }
.kv-list { display: flex; flex-direction: column; gap: 3px; font-size: 12px; }
.kv { display: flex; align-items: center; gap: 6px; color: var(--muted); font-variant-numeric: tabular-nums; }
.kv strong { color: var(--text); font-weight: 600; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; max-width: 172px; }
.cid-btn {
  border: 0; background: transparent; padding: 0; color: var(--text); font-family: ui-monospace, SFMono-Regular, monospace;
  font-size: 11.5px; cursor: pointer; text-decoration: underline dotted rgba(255,255,255,0.28);
}
.cid-btn:hover { color: #60a5fa; }
"""
    VSTATUS_HTML = r"""
<div class="stack vs-wrap">
  <div class="stack" style="gap:8px;">
    <h3 class="card-h">Voice Status</h3>
    <div class="st-state"><span class="dot" id="vs-dot"></span><span id="vs-txt">Disconnected</span></div>
    <div class="kv-list">
      <div class="kv"><span>Server:</span><strong id="vs-srv">-</strong></div>
      <div class="kv"><span>Channel:</span><strong id="vs-ch">-</strong></div>
      <div class="kv"><span>ID:</span><button type="button" class="cid-btn" id="vs-id" title="Copy Channel ID">-</button></div>
      <div class="kv"><span>Session:</span><strong id="vs-sess">0s</strong></div>
      <div class="kv" id="vs-cd-row" hidden><span>Auto-Leave:</span><strong id="vs-cd" style="color:var(--warn-text);">--</strong></div>
      <div class="kv"><span>Total Time:</span><strong id="vs-tot">0s</strong></div>
    </div>
  </div>
  <div class="row nowrap">
    <button type="button" class="btn sm" id="vs-info" style="flex:1 1 0;">Details</button>
    <button type="button" class="btn sm" id="vs-logs" style="flex:1 1 0;">Logs</button>
    <button type="button" class="btn sm" id="vs-an" style="flex:1 1 0;">Analytics</button>
  </div>
</div>
"""
    VSTATUS_JS = SHARED_JS_HELPERS + r"""
let S = null;
const tick = () => {
  if (!S) return;
  const now = Date.now() / 1000;
  const sess = (S.connected && S.session_start_ts) ? Math.max(0, now - S.session_start_ts) : 0;
  const tot = Math.max(0, Number(S.recorded_total_seconds) || 0) + sess;
  nk.$('#vs-sess').textContent = fmtDur(sess);
  nk.$('#vs-tot').textContent = fmtDur(tot);
  const cdRow = nk.$('#vs-cd-row');
  if (S.connected && S.disconnect_deadline_ts && S.disconnect_deadline_ts > now) {
    cdRow.hidden = false; nk.$('#vs-cd').textContent = fmtDur(S.disconnect_deadline_ts - now);
  } else {
    cdRow.hidden = true;
  }
};
const apply = st => {
  if (!st) return;
  S = st;
  nk.$('#vs-dot').classList.toggle('live', !!S.connected);
  nk.$('#vs-txt').textContent = S.connected ? 'Connected' : 'Disconnected';
  nk.$('#vs-srv').textContent = S.connected ? (S.guild_name || '-') : '-';
  nk.$('#vs-ch').textContent = S.connected ? ('#' + (S.channel_name || '-')) : '-';
  nk.$('#vs-id').textContent = S.connected ? (S.channel_id || '-') : '-';
  tick();
};
const tm = setInterval(tick, 1000);
nk.cleanup(() => clearInterval(tm));
nk.$('#vs-id').onclick = function() { if (S && S.connected && S.channel_id) copyText(S.channel_id, this, 'Copied'); };
nk.$('#vs-info').onclick = () => nk.call('open_channel_info');
nk.$('#vs-logs').onclick = () => nk.call('open_logs', '');
nk.$('#vs-an').onclick = () => nk.call('open_analytics');
nk.on(m => { if (m && m.type === 'state') apply(m.data); });
if (window.NK && NK.ensureState) NK.ensureState(nk.key, apply); else nk.call('get_state').then(s => { if (s) apply(s); });
"""

    # ---- Card 4: Channel Status (locked height 204px on desktop, auto on mobile) ----
    CSTATUS_CSS = BASE_CSS + r"""
.cs-wrap { min-height: 204px; justify-content: space-between; }
@media (max-width: 900px) { .cs-wrap { min-height: auto; } }
"""
    CSTATUS_HTML = r"""
<div class="stack cs-wrap">
  <div class="stack">
    <div class="between">
      <h3 class="card-h">Channel Status</h3>
      <span class="dim" id="cs-perm"></span>
    </div>
    <div class="field">
      <span class="lbl">Voice Channel Status</span>
      <input type="text" class="inp" id="cs-in" placeholder="Join a channel to set status" disabled />
    </div>
  </div>
  <div class="row">
    <button type="button" class="btn primary" id="cs-set" disabled>Set Status</button>
    <button type="button" class="btn" id="cs-clr" disabled>Clear</button>
  </div>
</div>
"""
    CSTATUS_JS = r"""
let edited = false, lastCid = '';
const apply = S => {
  if (!S) return;
  if ((S.channel_id || '') !== lastCid) { lastCid = S.channel_id || ''; edited = false; }
  const ok = !!(S.connected && S.can_set_status);
  const inp = nk.$('#cs-in');
  inp.disabled = !ok;
  nk.$('#cs-set').disabled = !ok;
  nk.$('#cs-clr').disabled = !ok;
  inp.placeholder = S.connected ? (ok ? 'Set channel status' : 'No status permission in this channel') : 'Join a channel to set status';
  nk.$('#cs-perm').textContent = S.connected && !ok ? 'No permission' : '';
  if (!edited && S.connected) inp.value = S.channel_status_value || '';
  if (!S.connected) { inp.value = ''; edited = false; }
};
nk.$('#cs-in').oninput = () => { edited = true; };
nk.$('#cs-in').onkeydown = e => { if (e.key === 'Enter') { e.preventDefault(); nk.$('#cs-set').click(); } };
nk.$('#cs-set').onclick = () => { edited = false; nk.call('set_channel_status', nk.$('#cs-in').value); };
nk.$('#cs-clr').onclick = () => { edited = false; nk.call('clear_channel_status'); };
nk.on(m => { if (m && m.type === 'state') apply(m.data); });
if (window.NK && NK.ensureState) NK.ensureState(nk.key, apply); else nk.call('get_state').then(s => { if (s) apply(s); });
"""

    # ---- Card 5: Voice Controls (sleek 4-column control strip, locked height 106px) ----
    CTRLS_CSS = BASE_CSS + r"""
.ctrls-wrap { min-height: 106px; justify-content: space-between; }
.ctrl-bar { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 8px; }
.ctrl-btn {
  display: flex; align-items: center; justify-content: space-between; gap: 8px;
  height: 52px; padding: 0 12px; border-radius: 9px;
  background: var(--surface-subtle); border: 1px solid var(--line-strong);
  color: var(--text); cursor: pointer; text-align: left;
  transition: background 140ms var(--ease-out), border-color 140ms var(--ease-out), transform 120ms var(--ease-out), opacity 140ms var(--ease-out);
}
.ctrl-btn:hover:not(:disabled) { background: rgba(255,255,255,0.06); border-color: rgba(255,255,255,0.22); }
.ctrl-btn:active:not(:disabled) { transform: scale(0.98); }
.ctrl-btn:disabled { opacity: 0.42; cursor: not-allowed; }
.ctrl-btn.on { background: var(--primary-soft); border-color: rgba(0, 111, 238, 0.55); }
.ctrl-left { display: flex; align-items: center; gap: 9px; min-width: 0; }
.ctrl-ico { width: 16px; height: 16px; flex: 0 0 auto; color: var(--muted); transition: color 140ms var(--ease-out); }
.ctrl-btn.on .ctrl-ico { color: #60a5fa; }
.ctrl-meta { display: flex; flex-direction: column; min-width: 0; }
.ctrl-name { font-size: 12.5px; font-weight: 600; line-height: 1.2; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.ctrl-st { font-size: 11px; color: var(--dim); line-height: 1.2; margin-top: 2px; }
.ctrl-btn.on .ctrl-st { color: #93c5fd; }
.ctrl-ind { width: 7px; height: 7px; border-radius: 50%; background: rgba(255,255,255,0.16); flex: 0 0 auto; transition: background 140ms var(--ease-out); }
.ctrl-btn.on .ctrl-ind { background: var(--primary); }
@media (max-width: 1120px) { .ctrl-bar { grid-template-columns: repeat(2, minmax(0, 1fr)); } .ctrls-wrap { height: auto; } }
"""
    CTRLS_HTML = r"""
<div class="stack ctrls-wrap">
  <h3 class="card-h">Voice Controls</h3>
  <div class="ctrl-bar">
    <button type="button" class="ctrl-btn" id="ct-mute" disabled>
      <span class="ctrl-left">
        <svg class="ctrl-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 2a3 3 0 0 0-3 3v7a3 3 0 0 0 6 0V5a3 3 0 0 0-3-3Z"/><path d="M19 10v2a7 7 0 0 1-14 0v-2"/><line x1="12" x2="12" y1="19" y2="22"/></svg>
        <span class="ctrl-meta"><span class="ctrl-name">Mute</span><span class="ctrl-st" id="cts-mute">Off</span></span>
      </span>
      <span class="ctrl-ind"></span>
    </button>
    <button type="button" class="ctrl-btn" id="ct-deaf" disabled>
      <span class="ctrl-left">
        <svg class="ctrl-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 14h3a2 2 0 0 1 2 2v3a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-7a9 9 0 0 1 18 0v7a2 2 0 0 1-2 2h-1a2 2 0 0 1-2-2v-3a2 2 0 0 1 2-2h3"/></svg>
        <span class="ctrl-meta"><span class="ctrl-name">Deafen</span><span class="ctrl-st" id="cts-deaf">Off</span></span>
      </span>
      <span class="ctrl-ind"></span>
    </button>
    <button type="button" class="ctrl-btn" id="ct-stream" disabled>
      <span class="ctrl-left">
        <svg class="ctrl-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="20" height="14" x="2" y="3" rx="2"/><line x1="8" x2="16" y1="21" y2="21"/><line x1="12" x2="12" y1="17" y2="21"/></svg>
        <span class="ctrl-meta"><span class="ctrl-name">Stream</span><span class="ctrl-st" id="cts-stream">Off</span></span>
      </span>
      <span class="ctrl-ind"></span>
    </button>
    <button type="button" class="ctrl-btn" id="ct-video" disabled>
      <span class="ctrl-left">
        <svg class="ctrl-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m16 13 5.223 3.482a.5.5 0 0 0 .777-.416V7.87a.5.5 0 0 0-.752-.432L16 10.5"/><rect x="2" y="6" width="14" height="12" rx="2"/></svg>
        <span class="ctrl-meta"><span class="ctrl-name">Camera</span><span class="ctrl-st" id="cts-video">Off</span></span>
      </span>
      <span class="ctrl-ind"></span>
    </button>
  </div>
</div>
"""
    CTRLS_JS = r"""
let S = null;
const apply = st => {
  if (!st) return;
  S = st;
  const c = S.controls || {};
  ['mute', 'deaf', 'stream', 'video'].forEach(k => {
    const btn = nk.$('#ct-' + k);
    const active = !!(S.connected && c[k]);
    btn.disabled = !S.connected;
    btn.classList.toggle('on', active);
    nk.$('#cts-' + k).textContent = active ? 'On' : 'Off';
  });
};
['mute', 'deaf', 'stream', 'video'].forEach(k => {
  nk.$('#ct-' + k).onclick = () => {
    if (!S || !S.connected) return;
    const btn = nk.$('#ct-' + k);
    const nextOn = !btn.classList.contains('on');
    btn.classList.toggle('on', nextOn);
    nk.$('#cts-' + k).textContent = nextOn ? 'On' : 'Off';
    nk.call('set_control', { key: k });
  };
});
nk.on(m => { if (m && m.type === 'state') apply(m.data); });
if (window.NK && NK.ensureState) NK.ensureState(nk.key, apply); else nk.call('get_state').then(s => { if (s) apply(s); });
"""

    # ---- Card 6: Automation & Settings (locked height 226px so right & left columns end evenly) ----
    AUTO_CSS = BASE_CSS + r"""
.auto-wrap { height: 226px; }
.auto-wrap .tabs { flex-wrap: nowrap; overflow-x: auto; scrollbar-width: none; gap: 2px; }
.auto-wrap .tabs::-webkit-scrollbar { display: none; }
.auto-wrap .tab-btn { white-space: nowrap; flex: 0 0 auto; font-size: 11.5px; padding: 6px 9px; }
.auto-pane { flex: 1 1 auto; min-height: 0; overflow-y: auto; }
.pc-grid { display: flex; align-items: flex-end; gap: 6px; flex-wrap: wrap; }
.pc-item { display: flex; flex-direction: column; gap: 2px; }
.pc-item span { font-size: 10px; color: var(--dim); }
.sw-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 6px 18px; }
.plist { display: flex; flex-direction: column; gap: 6px; max-height: 112px; overflow-y: auto; }
.pitem { display: flex; align-items: center; justify-content: space-between; gap: 10px; padding: 7px 10px; border-radius: 9px; background: var(--surface-subtle); border: 1px solid var(--line); }
.chips { display: flex; flex-wrap: wrap; gap: 6px; max-height: 52px; overflow-y: auto; }
.chip { display: inline-flex; align-items: center; gap: 6px; padding: 2px 8px; border-radius: 999px; background: var(--surface-subtle); border: 1px solid var(--line-strong); font-size: 11.5px; font-family: ui-monospace, SFMono-Regular, monospace; }
.chip button { border: 0; background: none; color: var(--muted); cursor: pointer; padding: 0 2px; font-size: 13px; line-height: 1; }
.chip button:hover { color: #fca5a5; }
@media (max-width: 900px) { .auto-wrap { height: auto; } }
@media (max-width: 560px) { .sw-grid { grid-template-columns: 1fr; } }
"""
    AUTO_HTML = r"""
<div class="stack auto-wrap">
  <h3 class="card-h">Automation &amp; Settings</h3>
  <div class="tabs" id="at-tabs">
    <button type="button" class="tab-btn active" data-tab="prot">Protection</button>
    <button type="button" class="tab-btn" data-tab="slash">Slash &amp; Alerts</button>
    <button type="button" class="tab-btn" data-tab="follow">Follow &amp; Timer</button>
    <button type="button" class="tab-btn" data-tab="presets">Presets</button>
    <button type="button" class="tab-btn" data-tab="watch">Watch &amp; Snipe</button>
    <button type="button" class="tab-btn" data-tab="pacing">Pacing &amp; View</button>
    <button type="button" class="tab-btn" data-tab="sound">Soundboard</button>
  </div>

  <div class="stack auto-pane" data-pane="prot">
    <div class="sw-grid">
      <div class="sw-row" data-auto="auto_reconnect"><span class="sw-track" id="asw-auto_reconnect"></span><span class="sw-lbl">Auto-Reconnect</span></div>
      <div class="sw-row" data-auto="alt_auto_reconnect"><span class="sw-track" id="asw-alt_auto_reconnect"></span><span class="sw-lbl">Alt Auto-Reconnect</span></div>
      <div class="sw-row" data-auto="lock_channel"><span class="sw-track" id="asw-lock_channel"></span><span class="sw-lbl">Lock Channel (Anti-Move)</span></div>
      <div class="sw-row" data-auto="leave_when_alone"><span class="sw-track" id="asw-leave_when_alone"></span><span class="sw-lbl">Leave When Alone</span></div>
    </div>
  </div>

  <div class="stack auto-pane" data-pane="slash" hidden>
    <div class="sw-grid">
      <div class="sw-row" data-auto="ephemeral"><span class="sw-track" id="asw-ephemeral"></span><span class="sw-lbl">Ephemeral Responses</span></div>
      <div class="sw-row" data-auto="use_theme"><span class="sw-track" id="asw-use_theme"></span><span class="sw-lbl">Nighty V2 Theme</span></div>
      <div class="sw-row" data-auto="detailed_status"><span class="sw-track" id="asw-detailed_status"></span><span class="sw-lbl">Detailed /vc status</span></div>
      <div class="sw-row" data-auto="activity_alerts"><span class="sw-track" id="asw-activity_alerts"></span><span class="sw-lbl">Voice Activity Alerts</span></div>
    </div>
  </div>

  <div class="stack auto-pane" data-pane="follow" hidden>
    <div class="sw-row" data-auto="auto_follow"><span class="sw-track" id="asw-auto_follow"></span><span class="sw-lbl">Auto-Follow User</span></div>
    <div class="row stack-sm">
      <input type="text" class="inp" id="af-id" placeholder="Discord User ID" style="min-height:33px;flex:1 1 auto;" />
      <button type="button" class="btn sm primary" id="af-save">Save Target</button>
    </div>
    <div class="field" style="padding-top:6px;border-top:1px solid var(--line);">
      <div class="lbl"><span>Auto-Disconnect Timer</span><strong id="at-tlbl" style="color:var(--text);">Off</strong></div>
      <div class="row nowrap">
        <input type="range" min="0" max="120" value="0" id="at-rng" style="flex:1 1 auto;accent-color:#006FEE;cursor:pointer;" />
        <button type="button" class="btn sm primary" id="at-tsave">Save Timer</button>
      </div>
    </div>
  </div>

  <div class="stack auto-pane" data-pane="presets" hidden>
    <div class="row stack-sm">
      <input type="text" class="inp" id="ap-name" placeholder="Preset name" style="min-height:33px;flex:1 1 auto;" />
      <button type="button" class="btn sm primary" id="ap-save">Save Current</button>
    </div>
    <div class="plist" id="ap-list"></div>
  </div>

  <div class="stack auto-pane" data-pane="watch" hidden>
    <div class="row stack-sm">
      <input type="text" class="inp" id="aw-id" placeholder="Discord User ID" style="min-height:33px;flex:1 1 auto;" />
      <button type="button" class="btn sm primary" id="aw-add">Watch</button>
      <button type="button" class="btn sm success" id="aw-join" disabled>Join Sighted</button>
    </div>
    <div class="chips" id="aw-chips"></div>
    <div class="between" style="padding-top:6px;border-top:1px solid var(--line);margin-top:auto;">
      <div>
        <div style="font-size:12px;font-weight:600;">Channel Capacity Sniper</div>
        <div class="dim" id="aw-snipe-txt">Pick a full channel to arm Sniper.</div>
      </div>
      <button type="button" class="btn danger-soft sm" id="aw-snipe">Snipe Selected VC</button>
    </div>
    <div class="dim" id="aw-last">No sightings yet.</div>
  </div>

  <div class="stack auto-pane" data-pane="pacing" hidden>
    <div class="sw-row" data-auto="auto_view_stream"><span class="sw-track" id="asw-auto_view_stream"></span><span class="sw-lbl">Auto-View Stream (Alts)</span></div>
    <div class="row stack-sm">
      <input type="text" class="inp" id="av-id" placeholder="Target User ID (blank = any streamer)" style="min-height:33px;flex:1 1 auto;" />
      <button type="button" class="btn sm primary" id="av-save">Save Target</button>
    </div>
    <div class="field" style="padding-top:6px;border-top:1px solid var(--line);">
      <div class="pc-grid">
        <div class="pc-item"><span>Stagger Min (s)</span><input type="number" step="0.1" min="0.2" max="15" class="inp" id="pc-jmin" style="min-height:30px;width:68px;padding:0 6px;font-size:12px;" /></div>
        <div class="pc-item"><span>Stagger Max (s)</span><input type="number" step="0.1" min="0.5" max="30" class="inp" id="pc-jmax" style="min-height:30px;width:68px;padding:0 6px;font-size:12px;" /></div>
        <div class="pc-item"><span>Anti-Move (s)</span><input type="number" step="0.1" min="0.6" max="30" class="inp" id="pc-am" style="min-height:30px;width:68px;padding:0 6px;font-size:12px;" /></div>
        <div class="pc-item"><span>Reconnect (s)</span><input type="number" step="0.5" min="1" max="60" class="inp" id="pc-rb" style="min-height:30px;width:68px;padding:0 6px;font-size:12px;" /></div>
        <button type="button" class="btn sm primary" id="pc-save" style="height:30px;">Save</button>
      </div>
    </div>
  </div>

  <div class="stack auto-pane" data-pane="sound" hidden>
    <div class="row nowrap">
      <div id="sb-dd" style="flex:1 1 auto;min-width:0;"></div>
      <button type="button" class="btn sm" id="sb-ref">Refresh</button>
      <button type="button" class="btn sm primary" id="sb-play">Play</button>
    </div>
    <div class="dim" id="sb-hint">Join a server voice channel and click Refresh to load its soundboard.</div>
  </div>
</div>
"""
    AUTO_JS = SHARED_JS_HELPERS + r"""
const sbDD = createDropdown(nk.$('#sb-dd'), { placeholder: 'Select soundboard sound...', searchable: true, searchPlaceholder: 'Filter sounds...' });
const setSw = (id, on) => { const e = nk.$('#' + id); if (e) e.classList.toggle('on', !!on); };
const apply = S => {
  if (!S) return;
  const a = S.automation || {}, sl = S.slash || {};
  ['auto_reconnect', 'alt_auto_reconnect', 'lock_channel', 'leave_when_alone', 'activity_alerts', 'auto_follow', 'auto_view_stream'].forEach(k => setSw('asw-' + k, a[k]));
  ['ephemeral', 'use_theme', 'detailed_status'].forEach(k => setSw('asw-' + k, sl[k]));
  if (nk.root.activeElement !== nk.$('#af-id')) nk.$('#af-id').value = a.follow_target_id || '';
  if (nk.root.activeElement !== nk.$('#av-id')) nk.$('#av-id').value = a.auto_view_target_id || '';
  const pc = a.pacing || {};
  if (nk.root.activeElement !== nk.$('#pc-jmin')) nk.$('#pc-jmin').value = String(pc.join_min ?? 1.0);
  if (nk.root.activeElement !== nk.$('#pc-jmax')) nk.$('#pc-jmax').value = String(pc.join_max ?? 2.0);
  if (nk.root.activeElement !== nk.$('#pc-am')) nk.$('#pc-am').value = String(pc.anti_move ?? 3.0);
  if (nk.root.activeElement !== nk.$('#pc-rb')) nk.$('#pc-rb').value = String(pc.reconnect_base ?? 3.0);
  const sbs = Array.isArray(S.soundboard) ? S.soundboard : [];
  const curSb = sbDD.getValue();
  const nextSb = sbs.some(s => String(s.id) === String(curSb)) ? curSb : (sbs[0] ? sbs[0].id : '');
  sbDD.setItems(sbs.map(s => ({ id: s.id, title: (s.emoji ? s.emoji + ' ' : '') + s.name })), nextSb);
  nk.$('#sb-play').disabled = !S.connected || !sbs.length;
  nk.$('#sb-hint').textContent = !S.connected
    ? 'Join a voice channel to trigger soundboard sounds.'
    : (sbs.length ? `${sbs.length} sound(s) loaded for ${S.guild_name || 'this server'}.` : 'Click Refresh to load soundboard sounds for this server.');
  if (nk.root.activeElement !== nk.$('#at-rng')) {
    nk.$('#at-rng').value = String(a.timer_minutes || 0);
    nk.$('#at-tlbl').textContent = a.timer_minutes > 0 ? `${a.timer_minutes} min` : 'Off';
  }
  const pl = nk.$('#ap-list'); pl.innerHTML = '';
  const prs = Array.isArray(S.presets) ? S.presets : [];
  if (!prs.length) {
    const d = document.createElement('div'); d.className = 'dim'; d.textContent = 'No presets saved.'; pl.appendChild(d);
  } else {
    prs.forEach(pr => {
      const it = document.createElement('div'); it.className = 'pitem';
      const info = document.createElement('div');
      const nm = document.createElement('div'); nm.style.cssText = 'font-weight:600;font-size:12.5px;'; nm.textContent = pr.name;
      const fl = []; if (pr.muted) fl.push('Mute'); if (pr.deafened) fl.push('Deaf'); if (pr.streaming) fl.push('Stream'); if (pr.camera_on) fl.push('Cam');
      const sb = document.createElement('div'); sb.className = 'dim'; sb.textContent = `#${pr.channel_name} · ${pr.guild_name} (${fl.length ? fl.join(', ') : 'Open mic'})`;
      info.append(nm, sb);
      const ac = document.createElement('div'); ac.className = 'row nowrap';
      const lb = document.createElement('button'); lb.type = 'button'; lb.className = 'btn sm primary'; lb.textContent = 'Load'; lb.onclick = () => nk.call('preset_load', pr.name);
      const db = document.createElement('button'); db.type = 'button'; db.className = 'btn sm danger-soft'; db.textContent = 'Delete'; db.onclick = () => nk.call('preset_delete', pr.name);
      ac.append(lb, db); it.append(info, ac); pl.appendChild(it);
    });
  }
  const w = S.watchlist || { ids: [], last_sighting: null };
  const ch = nk.$('#aw-chips'); ch.innerHTML = '';
  (w.ids || []).forEach(uid => {
    const c = document.createElement('span'); c.className = 'chip'; c.textContent = uid + ' ';
    const x = document.createElement('button'); x.type = 'button'; x.textContent = '\u00d7'; x.onclick = () => nk.call('watch_remove', uid);
    c.appendChild(x); ch.appendChild(c);
  });
  nk.$('#aw-join').disabled = !w.last_sighting;
  nk.$('#aw-last').textContent = w.last_sighting
    ? `Last sighted: ${w.last_sighting.name} in #${w.last_sighting.channel_name} (${w.last_sighting.guild_name})`
    : `Watching ${(w.ids || []).length} user(s).`;
  const sn = S.sniper;
  nk.$('#aw-snipe').textContent = sn ? 'Cancel Snipe' : 'Snipe Selected VC';
  nk.$('#aw-snipe-txt').textContent = sn ? `Armed on #${sn.channel_name}. Joins when a slot opens.` : 'Pick a full channel to arm Sniper.';
};
nk.$$('#at-tabs .tab-btn').forEach(btn => {
  btn.onclick = () => {
    nk.$$('#at-tabs .tab-btn').forEach(b => b.classList.toggle('active', b === btn));
    const t = btn.dataset.tab;
    nk.$$('[data-pane]').forEach(p => { p.hidden = p.dataset.pane !== t; });
  };
});
nk.$$('[data-auto]').forEach(r => {
  r.onclick = () => {
    const sw = nk.$('#asw-' + r.dataset.auto);
    if (sw && r.dataset.auto !== 'auto_follow') sw.classList.toggle('on');
    nk.call('set_auto', r.dataset.auto);
  };
});
nk.$('#af-save').onclick = () => nk.call('set_follow_target', nk.$('#af-id').value);
nk.$('#av-save').onclick = () => nk.call('set_auto_view_target', nk.$('#av-id').value);
nk.$('#pc-save').onclick = () => nk.call('save_pacing', {
  join_min: Number(nk.$('#pc-jmin').value),
  join_max: Number(nk.$('#pc-jmax').value),
  anti_move: Number(nk.$('#pc-am').value),
  reconnect_base: Number(nk.$('#pc-rb').value),
});
nk.$('#sb-ref').onclick = () => nk.call('soundboard_refresh');
nk.$('#sb-play').onclick = () => { const id = sbDD.getValue(); if (id) nk.call('soundboard_play', id); };
nk.$('#at-rng').oninput = e => { const v = Number(e.target.value) || 0; nk.$('#at-tlbl').textContent = v > 0 ? `${v} min` : 'Off'; };
nk.$('#at-tsave').onclick = () => nk.call('save_timer', Number(nk.$('#at-rng').value) || 0);
nk.$('#ap-save').onclick = () => nk.call('preset_save', nk.$('#ap-name').value).then(ok => { if (ok) nk.$('#ap-name').value = ''; });
nk.$('#ap-name').onkeydown = e => { if (e.key === 'Enter') { e.preventDefault(); nk.$('#ap-save').click(); } };
nk.$('#aw-add').onclick = () => nk.call('watch_add', nk.$('#aw-id').value).then(ok => { if (ok) nk.$('#aw-id').value = ''; });
nk.$('#aw-join').onclick = () => nk.call('watch_join');
nk.$('#aw-snipe').onclick = () => nk.call('snipe_toggle', {});
nk.on(m => { if (m && m.type === 'state') apply(m.data); });
if (window.NK && NK.ensureState) NK.ensureState(nk.key, apply); else nk.call('get_state').then(s => { if (s) apply(s); });
"""

    # ---- Card 7: Multi-Token Accounts (locked height 268px on desktop, auto on mobile) ----
    TOK_ADD_CSS = BASE_CSS + r"""
.ta-wrap { min-height: 268px; }
.ta-pane { flex: 1 1 auto; justify-content: space-between; }
.sw-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 6px 16px; }
@media (max-width: 900px) { .ta-wrap { min-height: auto; } }
@media (max-width: 560px) { .sw-grid { grid-template-columns: 1fr; } }
"""
    TOK_ADD_HTML = r"""
<div class="stack ta-wrap">
  <h3 class="card-h">Multi-Token Accounts</h3>
  <div class="tabs" id="ta-tabs">
    <button type="button" class="tab-btn active" data-ttab="add">Add Account</button>
    <button type="button" class="tab-btn" data-ttab="import">Bulk Import</button>
    <button type="button" class="tab-btn" data-ttab="bulk">Bulk Controls</button>
  </div>

  <div class="stack ta-pane" data-tpane="add">
    <div class="stack">
      <div class="field">
        <span class="lbl">Discord User Token</span>
        <div class="row nowrap">
          <input type="password" class="inp" id="ta-tok" autocomplete="new-password" spellcheck="false" placeholder="Paste user token" />
          <button type="button" class="btn" id="ta-eye">Show</button>
        </div>
      </div>
      <div class="row stack-sm">
        <div class="field" style="flex:1 1 auto;">
          <span class="lbl">Label</span>
          <input type="text" class="inp" id="ta-lbl" placeholder="Optional label" />
        </div>
        <div class="field" style="width:136px;flex:0 0 auto;">
          <span class="lbl">Platform</span>
          <div id="ta-plat-dd"></div>
        </div>
      </div>
    </div>
    <div class="between">
      <span class="dim" id="ta-msg"></span>
      <button type="button" class="btn primary" id="ta-sub">Add Account</button>
    </div>
  </div>

  <div class="stack ta-pane" data-tpane="import" hidden>
    <textarea class="txt" id="ta-lines" spellcheck="false" placeholder="One per line: token or Label:token"></textarea>
    <div class="between">
      <span class="dim" id="ta-bmsg"></span>
      <button type="button" class="btn primary" id="ta-imp">Import Tokens</button>
    </div>
  </div>

  <div class="stack ta-pane" data-tpane="bulk" hidden>
    <div class="stack" style="gap:6px;">
      <div class="sw-grid">
        <div class="sw-row" data-bctrl="mute"><span class="sw-track" id="bsw-mute"></span><span class="sw-lbl">Microphone Mute</span></div>
        <div class="sw-row" data-bctrl="deaf"><span class="sw-track" id="bsw-deaf"></span><span class="sw-lbl">Audio Deafen</span></div>
        <div class="sw-row" data-bctrl="stream"><span class="sw-track" id="bsw-stream"></span><span class="sw-lbl">Screen Share</span></div>
        <div class="sw-row" data-bctrl="video"><span class="sw-track" id="bsw-video"></span><span class="sw-lbl">Video Camera</span></div>
      </div>
      <div class="sw-row" id="ta-mirror" style="padding-top:8px;border-top:1px solid var(--line);">
        <span class="sw-track" id="ta-mirror-sw"></span>
        <span class="sw-lbl">Mirror Primary Voice Controls to Alts</span>
      </div>
    </div>
    <div class="row">
      <button type="button" class="btn success sm" id="ba-join">Join All</button>
      <button type="button" class="btn primary sm" id="ba-apply">Apply Controls</button>
      <button type="button" class="btn sm" id="ba-chk">Check All</button>
      <button type="button" class="btn sm" id="ba-rec">Reconnect All</button>
      <button type="button" class="btn danger sm" id="ba-leave">Leave All</button>
    </div>
  </div>
</div>
"""
    TOK_ADD_JS = SHARED_JS_HELPERS + r"""
const platDD = createDropdown(nk.$('#ta-plat-dd'), { placeholder: 'Web' });
platDD.setItems([{ id: 'web', title: 'Web' }, { id: 'desktop', title: 'Desktop' }, { id: 'mobile', title: 'Mobile' }, { id: 'vr', title: 'VR' }], 'web');

const apply = S => {
  if (!S) return;
  const b = S.bulk || {}, c = S.controls || {};
  ['mute', 'deaf', 'stream', 'video'].forEach(k => nk.$('#bsw-' + k).classList.toggle('on', !!b[k]));
  nk.$('#ta-mirror-sw').classList.toggle('on', !!c.mirror);
};
nk.$$('#ta-tabs .tab-btn').forEach(btn => {
  btn.onclick = () => {
    nk.$$('#ta-tabs .tab-btn').forEach(b => b.classList.toggle('active', b === btn));
    const t = btn.dataset.ttab;
    nk.$$('[data-tpane]').forEach(p => { p.hidden = p.dataset.tpane !== t; });
  };
});
nk.$('#ta-eye').onclick = function() {
  const i = nk.$('#ta-tok'); i.type = i.type === 'password' ? 'text' : 'password';
  this.textContent = i.type === 'password' ? 'Show' : 'Hide';
};
const doAdd = () => {
  const b = nk.$('#ta-sub'); if (b.disabled) return;
  b.disabled = true; b.textContent = 'Verifying...';
  nk.$('#ta-msg').textContent = 'Checking token...'; nk.$('#ta-msg').style.color = '';
  nk.call('add_token', { token: nk.$('#ta-tok').value, name: nk.$('#ta-lbl').value, platform: platDD.getValue() || 'web' });
};
nk.$('#ta-sub').onclick = doAdd;
nk.$('#ta-tok').onkeydown = e => { if (e.key === 'Enter') { e.preventDefault(); doAdd(); } };
nk.$('#ta-lbl').onkeydown = e => { if (e.key === 'Enter') { e.preventDefault(); doAdd(); } };
nk.$('#ta-imp').onclick = () => {
  const b = nk.$('#ta-imp'); if (b.disabled) return;
  b.disabled = true; b.textContent = 'Importing...';
  nk.$('#ta-bmsg').textContent = 'Checking tokens...'; nk.$('#ta-bmsg').style.color = '';
  nk.call('bulk_import', nk.$('#ta-lines').value);
};
nk.$$('[data-bctrl]').forEach(r => { r.onclick = () => nk.call('bulk_control', r.dataset.bctrl); });
nk.$('#ta-mirror').onclick = () => {
  nk.$('#ta-mirror-sw').classList.toggle('on');
  nk.call('set_control', { key: 'mirror' });
};
nk.$('#ba-join').onclick = () => nk.call('bulk_action', 'join_all');
nk.$('#ba-apply').onclick = () => nk.call('bulk_action', 'apply_controls');
nk.$('#ba-chk').onclick = () => nk.call('bulk_action', 'check_all');
nk.$('#ba-rec').onclick = () => nk.call('bulk_action', 'reconnect_all');
nk.$('#ba-leave').onclick = () => nk.call('bulk_action', 'leave_all');
nk.on(m => {
  if (!m) return;
  if (m.type === 'state') apply(m.data);
  else if (m.type === 'tok_form') {
    const el = nk.$('#ta-msg'); el.textContent = m.message || ''; el.style.color = m.error ? '#fca5a5' : '#4ade80';
    if (m.clear) { nk.$('#ta-tok').value = ''; nk.$('#ta-tok').type = 'password'; nk.$('#ta-eye').textContent = 'Show'; nk.$('#ta-lbl').value = ''; }
    nk.$('#ta-sub').disabled = false; nk.$('#ta-sub').textContent = 'Add Account';
  } else if (m.type === 'bulk_form') {
    const el = nk.$('#ta-bmsg'); el.textContent = m.message || ''; el.style.color = m.error ? '#fca5a5' : '#4ade80';
    if (m.clear) nk.$('#ta-lines').value = '';
    nk.$('#ta-imp').disabled = false; nk.$('#ta-imp').textContent = 'Import Tokens';
  }
});
if (window.NK && NK.ensureState) NK.ensureState(nk.key, apply); else nk.call('get_state').then(s => { if (s) apply(s); });
"""

    # ---- Card 8: Account Destination (locked height 268px on desktop, auto on mobile) ----
    TOK_DEST_CSS = BASE_CSS + r"""
.td-wrap { min-height: 268px; justify-content: space-between; }
.ro-field {
  min-height: 36px; display: flex; align-items: center; justify-content: space-between; gap: 8px;
  padding: 0 11px; border-radius: 8px; border: 1px solid var(--line);
  background: var(--surface-subtle); color: var(--muted); font-size: 12.5px; font-weight: 500;
  cursor: default; user-select: none;
}
.ro-tag { font-size: 10.5px; color: var(--dim); font-weight: 600; }
@media (max-width: 900px) { .td-wrap { min-height: auto; } }
"""
    TOK_DEST_HTML = r"""
<div class="stack td-wrap">
  <div class="stack">
    <div class="between">
      <h3 class="card-h">Account Destination</h3>
      <button type="button" class="btn sm" id="td-ref">Refresh</button>
    </div>
    <div class="field">
      <span class="lbl">Managed Account</span>
      <div id="td-acct-dd"></div>
    </div>
    <div class="row stack-sm">
      <div class="field"><span class="lbl">Server</span><div id="td-srv-dd"></div></div>
      <div class="field"><span class="lbl">Voice Channel</span><div id="td-ch-dd"></div></div>
    </div>
    <div class="row stack-sm">
      <div class="field"><span class="lbl">Presence</span><div id="td-pres-dd"></div></div>
      <div class="field">
        <span class="lbl">Client Platform</span>
        <div class="ro-field" id="td-plat-val" title="Locked after adding so Discord does not revoke this token."><span id="td-plat-txt">-</span><span class="ro-tag">Locked</span></div>
      </div>
    </div>
  </div>
  <div class="between">
    <span class="dim" id="td-hint"></span>
    <button type="button" class="btn primary" id="td-join" disabled>Join Channel</button>
  </div>
</div>
"""
    TOK_DEST_JS = SHARED_JS_HELPERS + r"""
const acctDD = createDropdown(nk.$('#td-acct-dd'), {
  placeholder: 'Select an account',
  roundIcon: true,
  onChange: val => nk.call('dest_select_account', val),
});
const srvDD = createDropdown(nk.$('#td-srv-dd'), {
  placeholder: 'Select an account first',
  searchable: true,
  onChange: val => nk.call('dest_select_server', val),
});
const chDD = createDropdown(nk.$('#td-ch-dd'), {
  placeholder: 'Select a server first',
  onChange: val => nk.call('dest_select_channel', val),
});
const presDD = createDropdown(nk.$('#td-pres-dd'), {
  placeholder: 'Online',
  onChange: val => nk.call('dest_set_presence', val),
});
const PRES_ITEMS = [
  { id: 'online', title: 'Online', dot: '#22c55e' },
  { id: 'idle', title: 'Idle', dot: '#f59e0b' },
  { id: 'dnd', title: 'Do Not Disturb', dot: '#ef4444' },
  { id: 'invisible', title: 'Invisible', dot: '#71717a' },
];
const PLAT_LABELS = { web: 'Web', desktop: 'Desktop', mobile: 'Mobile', vr: 'VR' };
presDD.setItems(PRES_ITEMS, 'online');

const apply = S => {
  if (!S) return;
  const d = S.dest || {};
  const accts = (Array.isArray(S.accounts) ? S.accounts : []).filter(a => a.removable !== false);
  acctDD.setDisabled(!accts.length);
  acctDD.setItems(accts.map(a => ({ id: a.id, title: a.name, meta: a.status, icon_url: a.avatar_url || '', show_fallback_icon: true })), d.account_id || '');

  const has = !!d.account_id;
  srvDD.setDisabled(!has);
  presDD.setDisabled(!has);
  srvDD.setItems((d.servers || []).map(g => ({ id: g.id, title: g.title, icon_url: g.icon_url || '', show_fallback_icon: true })), d.guild_id || '');

  chDD.setDisabled(!d.guild_id || !(d.channels || []).length);
  chDD.setItems((d.channels || []).map(c => ({ id: c.id, title: '#' + c.name })), d.channel_id || '');

  nk.$('#td-join').disabled = !(d.account_id && d.guild_id && d.channel_id);
  nk.$('#td-hint').textContent = d.hint || '';
  const sel = accts.find(x => x.id === d.account_id);
  if (sel) {
    presDD.setValue(sel.presence_status || 'online');
    nk.$('#td-plat-txt').textContent = PLAT_LABELS[sel.platform || 'web'] || String(sel.platform || 'Web');
  } else {
    nk.$('#td-plat-txt').textContent = '-';
  }
};
nk.$('#td-ref').onclick = () => nk.call('dest_refresh');
nk.$('#td-join').onclick = () => nk.call('dest_join');
nk.on(m => { if (m && m.type === 'state') apply(m.data); });
if (window.NK && NK.ensureState) NK.ensureState(nk.key, apply); else nk.call('get_state').then(s => { if (s) apply(s); });
"""

    # ---- Card 9: Managed Accounts Table ----
    TOK_TBL_CSS = BASE_CSS + r"""
.tbl { display: flex; flex-direction: column; border-radius: 9px; background: var(--surface-subtle); border: 1px solid var(--line); overflow: hidden; }
.thead, .trow {
  display: grid;
  grid-template-columns: minmax(160px, 1.25fr) minmax(130px, 1fr) minmax(125px, 0.95fr) minmax(205px, 1.15fr) 186px;
  gap: 10px; align-items: center; padding: 10px 13px;
}
.thead { background: rgba(255,255,255,0.03); font-size: 11px; font-weight: 600; color: var(--muted); border-bottom: 1px solid var(--line); }
.trow { border-bottom: 1px solid var(--line); min-height: 58px; }
.trow:last-child { border-bottom: 0; }
.auser { display: flex; align-items: center; gap: 9px; min-width: 0; }
.aav { width: 32px; height: 32px; border-radius: 50%; object-fit: cover; background: rgba(255,255,255,0.07); flex: 0 0 auto; display: flex; align-items: center; justify-content: center; font-weight: 700; font-size: 12px; }
.ameta { display: flex; flex-direction: column; min-width: 0; }
.aname { font-size: 13px; font-weight: 600; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.asub { font-size: 11px; color: var(--dim); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-variant-numeric: tabular-nums; }
.ast { font-size: 12.5px; font-weight: 600; }
.ast.ok { color: var(--success-text); }
.ast.pend { color: var(--warn-text); }
.ast.err { color: #fca5a5; }
.aerr { font-size: 11px; color: #fca5a5; display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; }
.cbtns { display: flex; align-items: center; gap: 5px; flex-wrap: wrap; }
.cbtn {
  padding: 5px 8px; border-radius: 7px; border: 1px solid var(--line-strong);
  background: transparent; font-size: 11.5px; font-weight: 600; cursor: pointer;
  transition: background 140ms var(--ease-out), border-color 140ms var(--ease-out), transform 120ms var(--ease-out);
}
.cbtn:hover:not(:disabled) { background: rgba(255,255,255,0.07); }
.cbtn:active:not(:disabled) { transform: scale(0.96); }
.cbtn.on { background: var(--primary-soft); border-color: rgba(0,111,238,0.55); color: #60a5fa; }
.cbtn:disabled { opacity: 0.38; cursor: not-allowed; }
.empty { padding: 26px; text-align: center; color: var(--dim); font-size: 12.5px; }

.menu {
  position: fixed; inset: auto; margin: 0; z-index: 2147482500; min-width: 185px; max-width: calc(100vw - 16px); max-height: calc(100vh - 24px); overflow-y: auto; padding: 5px; border-radius: 10px;
  background: var(--pop-bg); border: 1px solid var(--pop-border); color: var(--text);
  box-shadow: 0 14px 36px rgba(0,0,0,0.65); backdrop-filter: blur(12px);
  display: flex; flex-direction: column; gap: 2px;
  animation: ddIn 130ms var(--ease-out);
}
.msep { height: 1px; background: var(--line); margin: 3px 4px; }
.mlbl { font-size: 10px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: var(--dim); padding: 4px 9px 2px; }
.mitem {
  width: 100%; border: 0; background: transparent; color: var(--text); border-radius: 7px;
  padding: 6px 9px; text-align: left; font-size: 12px; font-weight: 500; cursor: pointer;
  display: flex; align-items: center; justify-content: space-between; gap: 8px;
}
.mitem:hover { background: rgba(255,255,255,0.08); }
.mitem.danger { color: #fca5a5; }
@media (max-width: 960px) {
  .thead { display: none; }
  .trow { grid-template-columns: 1fr; gap: 8px; padding: 12px; }
}
@media (max-width: 640px) {
  #tt-q { width: 100% !important; }
  .cbtn { padding: 7px 10px; font-size: 12px; }
}
"""
    TOK_TBL_HTML = r"""
<div class="stack">
  <div class="between">
    <h3 class="card-h">Managed Accounts <span class="count-pill" id="tt-cnt">0 / 0 connected</span></h3>
    <div class="row">
      <input type="text" class="inp" id="tt-q" placeholder="Filter accounts..." style="width:190px;min-height:30px;font-size:12px;" />
      <div class="pager">
        <button type="button" id="tt-prev">&lsaquo;</button>
        <span id="tt-pg">1 / 1</span>
        <button type="button" id="tt-next">&rsaquo;</button>
      </div>
    </div>
  </div>
  <div class="tbl">
    <div class="thead">
      <span>Account</span><span>Destination</span><span>Gateway &amp; Ping</span><span>Voice Controls</span><span>Actions</span>
    </div>
    <div id="tt-rows"></div>
  </div>
</div>
"""
    TOK_TBL_JS = SHARED_JS_HELPERS + r"""
let S = null, page = 0, q = '', menuEl = null;
const closeMenu = () => { if (menuEl) { menuEl.remove(); menuEl = null; } };
if (window.NK && window.NK.closers) window.NK.closers.add(closeMenu);
const onEsc = e => { if (e.key === 'Escape') closeMenu(); };
const onScroll = e => { if (menuEl && ((e.composedPath && e.composedPath().includes(menuEl)) || (e.target && menuEl.contains(e.target)))) return; closeMenu(); };
document.addEventListener('click', closeMenu);
window.addEventListener('keydown', onEsc);
window.addEventListener('scroll', onScroll, true);
window.addEventListener('resize', closeMenu);
nk.cleanup(() => {
  if (window.NK && window.NK.closers) window.NK.closers.delete(closeMenu);
  document.removeEventListener('click', closeMenu);
  window.removeEventListener('keydown', onEsc);
  window.removeEventListener('scroll', onScroll, true);
  window.removeEventListener('resize', closeMenu);
  closeMenu();
});

const openMenu = (acct, anchor) => {
  closeMenu();
  if (window.NK && window.NK.closeAllMenus) window.NK.closeAllMenus(closeMenu);
  const m = document.createElement('div'); m.className = 'menu';
  m.setAttribute('popover', 'manual');
  m.onclick = e => e.stopPropagation();
  const item = (lbl, payload, cls, badge) => {
    const b = document.createElement('button'); b.type = 'button'; b.className = 'mitem' + (cls ? ' ' + cls : '');
    const l = document.createElement('span'); l.textContent = lbl; b.appendChild(l);
    if (badge) { const r = document.createElement('span'); r.style.cssText = 'font-size:10.5px;opacity:0.7;'; r.textContent = badge; b.appendChild(r); }
    b.onclick = e => { e.stopPropagation(); closeMenu(); nk.call('token_action', Object.assign({ id: acct.id }, payload)); };
    m.appendChild(b);
  };
  const sep = () => { const d = document.createElement('div'); d.className = 'msep'; m.appendChild(d); };
  const lbl = t => { const d = document.createElement('div'); d.className = 'mlbl'; d.textContent = t; m.appendChild(d); };

  if (acct.connected) {
    if (acct.watching_id) {
      item('Stop Viewing Stream', { action: 'stop_watch' }, '', acct.watching_name || acct.watching_id);
    }
    const streamers = Array.isArray(acct.channel_streamers) ? acct.channel_streamers : [];
    if (streamers.length) {
      sep(); lbl('View Stream');
      streamers.forEach(s => item(s.name || s.id, { action: 'watch_stream', streamer_id: s.id, streamer_name: s.name || '' }, '', acct.watching_id === s.id ? 'Viewing' : ''));
    }
    if (acct.watching_id || streamers.length) sep();
  }
  item('Reconnect Gateway', { action: 'reconnect' });
  item('Auto-Reconnect', { action: 'cycle_reconn' }, '', acct.auto_reconnect_override === null ? 'Global' : (acct.auto_reconnect_override ? 'On' : 'Off'));
  item('Channel Lock', { action: 'toggle_lock' }, '', acct.lock_channel ? 'On' : 'Off');
  sep(); lbl('Presence');
  [['online', 'Online'], ['idle', 'Idle'], ['dnd', 'DND'], ['invisible', 'Invisible']].forEach(([v, t]) => item(t, { action: 'presence', value: v }, '', acct.presence_status === v ? 'Active' : ''));
  sep();
  item('Copy Token', { action: 'copy_token' });
  item('Remove Account', { action: 'remove' }, 'danger');

  nk.root.appendChild(m); menuEl = m;
  try { if (m.showPopover) m.showPopover(); } catch (e) {}
  const r = anchor.getBoundingClientRect(), mr = m.getBoundingClientRect();
  const up = (window.innerHeight - r.bottom) < mr.height + 12 && r.top > mr.height + 12;
  m.style.top = Math.round(up ? Math.max(8, r.top - mr.height - 6) : Math.min(window.innerHeight - mr.height - 8, r.bottom + 6)) + 'px';
  m.style.left = Math.round(Math.max(8, Math.min(window.innerWidth - mr.width - 8, r.right - mr.width))) + 'px';
};

const draw = () => {
  const host = nk.$('#tt-rows'); if (!host || !S) return;
  const all = Array.isArray(S.accounts) ? S.accounts : [];
  nk.$('#tt-cnt').textContent = `${all.filter(a => a.connected).length} / ${all.length} connected`;
  const t = q.trim().toLowerCase();
  const list = t ? all.filter(a => (a.name || '').toLowerCase().includes(t) || (a.account_id || '').includes(t) || (a.server || '').toLowerCase().includes(t)) : all;
  const per = 5, pages = Math.max(1, Math.ceil(list.length / per));
  page = Math.min(Math.max(0, page), pages - 1);
  nk.$('#tt-pg').textContent = `${page + 1} / ${pages}`;
  nk.$('#tt-prev').disabled = page <= 0; nk.$('#tt-next').disabled = page >= pages - 1;
  host.innerHTML = '';
  if (!list.length) {
    const e = document.createElement('div'); e.className = 'empty'; e.textContent = all.length ? 'No matching accounts' : 'No managed accounts.'; host.appendChild(e); return;
  }
  const now = Date.now() / 1000;
  list.slice(page * per, (page + 1) * per).forEach(a => {
    const row = document.createElement('div'); row.className = 'trow';
    const c1 = document.createElement('div'); c1.className = 'auser';
    if (a.avatar_url) { const img = document.createElement('img'); img.className = 'aav'; img.src = a.avatar_url; img.alt = ''; c1.appendChild(img); }
    else { const fb = document.createElement('div'); fb.className = 'aav'; fb.textContent = (a.name || 'A').charAt(0).toUpperCase(); c1.appendChild(fb); }
    const m1 = document.createElement('div'); m1.className = 'ameta';
    const n1 = document.createElement('span'); n1.className = 'aname'; n1.textContent = a.name || 'Account';
    const s1 = document.createElement('span'); s1.className = 'asub'; s1.textContent = `${a.account_id} · ${a.platform || 'desktop'} · ${a.presence_status || 'online'}`;
    m1.append(n1, s1); c1.appendChild(m1);

    const c2 = document.createElement('div'); c2.className = 'ameta';
    const ch = document.createElement('span'); ch.className = 'aname'; ch.style.fontSize = '12.5px'; ch.textContent = a.channel || '-';
    const sv = document.createElement('span'); sv.className = 'asub'; sv.textContent = a.server || '-';
    c2.append(ch, sv);
    if (a.watching_id) {
      const vw = document.createElement('span'); vw.className = 'asub'; vw.style.color = '#60a5fa';
      vw.textContent = `Viewing ${a.watching_name || a.watching_id}`;
      c2.appendChild(vw);
    }

    const c3 = document.createElement('div'); c3.className = 'ameta';
    const sl = String(a.status || '').toLowerCase();
    const st = document.createElement('span');
    st.className = 'ast ' + (a.connected ? 'ok' : (sl.includes('reconn') || sl.includes('join') || sl.includes('start') ? 'pend' : (a.error ? 'err' : '')));
    st.textContent = a.status || 'Idle';
    const m3 = document.createElement('span'); m3.className = 'asub';
    m3.dataset.up = a.session_start_ts ? String(a.session_start_ts) : '';
    m3.dataset.pg = typeof a.ping_ms === 'number' ? String(a.ping_ms) : '';
    const pts = []; if (typeof a.ping_ms === 'number') pts.push(`${a.ping_ms}ms`); if (a.connected && a.session_start_ts) pts.push(fmtDur(now - a.session_start_ts));
    m3.textContent = pts.join(' · ') || 'Ready';
    c3.append(st, m3);
    if (a.error) { const er = document.createElement('span'); er.className = 'aerr'; er.title = a.error; er.textContent = a.error; c3.appendChild(er); }

    const c4 = document.createElement('div'); c4.className = 'cbtns';
    [['mute', 'Mute', a.muted], ['deaf', 'Deaf', a.deafened], ['stream', 'Stream', a.streaming], ['video', 'Cam', a.camera_on]].forEach(([k, l, on]) => {
      const b = document.createElement('button'); b.type = 'button'; b.className = 'cbtn' + (on ? ' on' : ''); b.disabled = !a.connected; b.textContent = l;
      b.onclick = () => nk.call('token_action', { id: a.id, action: k }); c4.appendChild(b);
    });

    const c5 = document.createElement('div'); c5.className = 'row nowrap';
    const jb = document.createElement('button'); jb.type = 'button';
    jb.className = 'btn sm ' + ((a.connected || a.pending) ? 'danger-soft' : 'primary');
    jb.disabled = a.removable === false;
    jb.textContent = (a.connected || a.pending) ? 'Leave' : 'Join';
    jb.onclick = () => nk.call('token_action', { id: a.id, action: (a.connected || a.pending) ? 'leave' : 'join' });
    const lb = document.createElement('button'); lb.type = 'button'; lb.className = 'btn sm'; lb.textContent = 'Logs';
    lb.onclick = () => nk.call('open_logs', a.id);
    const mb = document.createElement('button'); mb.type = 'button'; mb.className = 'btn sm'; mb.textContent = '\u22ee';
    mb.disabled = a.removable === false; mb.onclick = e => { e.stopPropagation(); openMenu(a, mb); };
    c5.append(jb, lb, mb);
    row.append(c1, c2, c3, c4, c5); host.appendChild(row);
  });
};
const tick = () => {
  const now = Date.now() / 1000;
  nk.$$('[data-up]').forEach(el => {
    const s = Number(el.dataset.up); if (!s) return;
    const pts = []; if (el.dataset.pg !== '') pts.push(`${el.dataset.pg}ms`); pts.push(fmtDur(now - s));
    el.textContent = pts.join(' · ');
  });
};
const tm = setInterval(tick, 1000);
nk.cleanup(() => clearInterval(tm));
nk.$('#tt-q').oninput = e => { q = e.target.value || ''; page = 0; draw(); };
nk.$('#tt-prev').onclick = () => { page = Math.max(0, page - 1); draw(); };
nk.$('#tt-next').onclick = () => { page += 1; draw(); };
nk.on(m => {
  if (!m) return;
  if (m.type === 'state') { S = m.data; draw(); }
  else if (m.type === 'copy') copyText(m.text, null);
});
const init = s => { if (s) { S = s; draw(); } }; if (window.NK && NK.ensureState) NK.ensureState(nk.key, init); else nk.call('get_state').then(init);
"""

    # ==================== UI UPDATE & LOGIC HANDLERS ====================

    dest_servers_cache = []
    dest_channels_cache = []
    pending_timer_minutes = timer_minutes(load_data().get("settings", {}).get("auto_disconnect_minutes"))
    ui_refs["ready"] = True

    def nk_safe_json(obj):
        return (
            json.dumps(obj, ensure_ascii=False)
            .replace("<", "\\u003c")
            .replace(">", "\\u003e")
            .replace("\u2028", "\\u2028")
            .replace("\u2029", "\\u2029")
        )

    def build_account_rows():
        data = load_tokens(readonly=True)
        rows = []
        if data.get("_load_error"):
            rows.append({
                "id": "storage-error",
                "account_id": "-",
                "name": "Token file error",
                "avatar_url": "",
                "server": "-",
                "channel": "-",
                "status": "Not loaded",
                "error": data["_load_error"],
                "ping_ms": None,
                "session_start_ts": None,
                "connected": False,
                "pending": False,
                "muted": False,
                "deafened": False,
                "streaming": False,
                "camera_on": False,
                "platform": "desktop",
                "presence_status": "online",
                "auto_reconnect_override": None,
                "lock_channel": False,
                "removable": False,
            })
        for item in data.get("tokens", []):
            if not isinstance(item, dict):
                continue
            tid = str(item.get("id") or "")
            name = str(item.get("label") or item.get("name") or "Account")
            client = token_clients.get(tid)
            in_vc = bool(client and client.is_in_vc)
            status_val = "Connected" if in_vc else (getattr(client, "status", "Idle") if client else "Not loaded")
            error_val = getattr(client, "last_error", "") if client else "Gateway client not initialized."
            server_info = "-"
            ch_info = "-"
            if client and client.current_guild_id:
                cgid = str(client.current_guild_id)
                gname = next((g.get("name") for g in client.guild_cache if str(g.get("id")) == cgid), None)
                if not gname:
                    pg = bot.get_guild(int(cgid)) if cgid.isdigit() else None
                    gname = getattr(pg, "name", None)
                server_info = str(gname or f"ID: {cgid}")
            elif item.get("preferred_guild_id"):
                pgid = str(item["preferred_guild_id"])
                gname = next((g.get("name") for g in (client.guild_cache if client else []) if str(g.get("id")) == pgid), None)
                server_info = str(gname or f"Saved ({pgid[-6:]})")

            if client and client.current_channel_id:
                ccid = str(client.current_channel_id)
                ch_obj = bot.get_channel(int(ccid)) if ccid.isdigit() else None
                if ch_obj:
                    ch_info = f"#{ch_obj.name}"
                else:
                    cname = next(
                        (c.get("name") for cl in client.channel_cache.values() for c in cl if str(c.get("id")) == ccid),
                        None,
                    )
                    ch_info = f"#{cname}" if cname else f"ID: {ccid}"
            elif item.get("preferred_channel_id"):
                pcid = str(item["preferred_channel_id"])
                cname = next(
                    (c.get("name") for cl in (client.channel_cache.values() if client else []) for c in cl if str(c.get("id")) == pcid),
                    None,
                )
                ch_info = f"#{cname} (saved)" if cname else "Saved destination"

            start_ts = (
                client.voice_session_started_at.timestamp()
                if (client and in_vc and isinstance(client.voice_session_started_at, datetime))
                else None
            )
            ch_streamers = []
            if client and in_vc and client.current_channel_id:
                ccid_str = str(client.current_channel_id)
                self_uid = str(client.user_id or "")
                seen_sids = {}
                ch_obj = bot.get_channel(int(ccid_str)) if ccid_str.isdigit() else None
                if ch_obj:
                    p_entries, _ = get_channel_participant_entries(ch_obj)
                    for pe in p_entries:
                        pid_s = str(pe.get("id") or "")
                        if pid_s and pid_s != self_uid and "Stream" in (pe.get("flags") or []):
                            seen_sids[pid_s] = str(pe.get("name") or pid_s)
                for sid_s in client._channel_streamers.get(ccid_str, set()):
                    if sid_s and sid_s != self_uid and sid_s not in seen_sids:
                        u_obj = bot.get_user(int(sid_s)) if sid_s.isdigit() and hasattr(bot, "get_user") else None
                        seen_sids[sid_s] = str(getattr(u_obj, "display_name", getattr(u_obj, "name", sid_s))) if u_obj else sid_s
                ch_streamers = [{"id": k, "name": v} for k, v in seen_sids.items()]
            rows.append({
                "id": tid,
                "account_id": str(client.user_id) if (client and client.user_id) else str(item.get("user_id") or f"{tid[:8]}..."),
                "name": name,
                "avatar_url": getattr(client, "avatar_url", "") if client else "",
                "server": server_info,
                "channel": ch_info,
                "channel_id": str(client.current_channel_id or "") if (client and in_vc) else "",
                "status": status_val,
                "error": error_val,
                "ping_ms": getattr(client, "latency_ms", None) if client else None,
                "session_start_ts": start_ts,
                "connected": in_vc,
                "pending": bool(client and client.desired_channel_id and not in_vc),
                "muted": bool(client.is_muted) if client else False,
                "deafened": bool(client.is_deafened) if client else False,
                "streaming": bool(client.desired_streaming) if client else False,
                "camera_on": bool(client.is_camera_on) if client else False,
                "watching_id": str(client.watching_streamer_id or "") if client else "",
                "watching_name": str(client.watching_streamer_name or "") if client else "",
                "channel_streamers": ch_streamers,
                "platform": getattr(client, "platform", item.get("platform", "desktop")),
                "presence_status": getattr(client, "presence_status", item.get("presence_status", "online")),
                "auto_reconnect_override": getattr(client, "auto_reconnect_override", None) if client else None,
                "lock_channel": bool(getattr(client, "lock_channel", item.get("lock_channel", False))),
                "removable": True,
            })
        return rows

    def build_dashboard_state():
        nonlocal selected_server_id, selected_channel_id
        cur = get_current_voice_channel()
        connected = cur is not None
        part_rows, resolved_members = get_channel_participant_entries(cur) if connected else ([], [])
        if connected:
            sync_participant_sessions(cur, resolved_members)
        data = load_data(readonly=True)

        raw_guilds = list(getattr(bot, "guilds", []) or [])
        icon_cache = runtime_state.setdefault("guild_icon_cache", {})
        guilds = sorted(raw_guilds, key=lambda g: str(getattr(g, "name", "")).casefold())
        servers = []
        for g in guilds:
            gid_s = str(g.id)
            g_name = str(g.name)
            g_icon_key = (gid_s, g_name, str(getattr(g, "icon", "") or ""))
            cached_ico = icon_cache.get(g_icon_key)
            if cached_ico is None:
                cached_ico = get_guild_icon_url(g)
                if len(icon_cache) > 400:
                    icon_cache.clear()
                icon_cache[g_icon_key] = cached_ico
            servers.append({"id": gid_s, "title": g_name, "icon_url": cached_ico})

        if not selected_server_id and connected and getattr(cur, "guild", None):
            selected_server_id = str(cur.guild.id)
            selected_channel_id = str(cur.id)

        channels = []
        if selected_server_id and str(selected_server_id).isdigit():
            sel_g = bot.get_guild(int(selected_server_id))
            if sel_g:
                vcs = list(getattr(sel_g, "voice_channels", []) or [])
                seen = {getattr(c, "id", None) for c in vcs}
                for sc in getattr(sel_g, "stage_channels", []) or []:
                    if getattr(sc, "id", None) not in seen:
                        vcs.append(sc)
                for vc in vcs:
                    cnt, _ = get_channel_participant_entries(vc)
                    channels.append({
                        "id": str(vc.id),
                        "name": str(vc.name),
                        "count": len(cnt),
                        "limit": int(getattr(vc, "user_limit", 0) or 0),
                    })
                if channels and (not selected_channel_id or not any(c["id"] == str(selected_channel_id) for c in channels)):
                    selected_channel_id = channels[0]["id"]

        presets_list = [
            {
                "name": k,
                "guild_name": str(v.get("guild_name") or "Server"),
                "channel_name": str(v.get("channel_name") or "voice"),
                "muted": bool(v.get("muted", False)),
                "deafened": bool(v.get("deafened", False)),
                "streaming": bool(v.get("streaming", False)),
                "camera_on": bool(v.get("camera_on", False)),
            }
            for k, v in (data.get("presets") or {}).items()
            if isinstance(v, dict)
        ]

        chan_status_val = ""
        if connected:
            cached_cs = runtime_state.get("channel_status_cache", {})
            if str(cur.id) in cached_cs:
                chan_status_val = str(cached_cs[str(cur.id)] or "")
            else:
                chan_status_val = str(getattr(cur, "voice_status", None) or getattr(cur, "status", None) or "")

        return {
            "version": SCRIPT_VERSION,
            "connected": connected,
            "guild_name": str(cur.guild.name) if connected else "",
            "channel_name": str(cur.name) if connected else "",
            "channel_id": str(cur.id) if connected else "",
            "can_set_status": can_set_voice_channel_status(cur) if connected else False,
            "channel_status_value": chan_status_val,
            "session_start_ts": connection_start_time.timestamp() if (connected and connection_start_time) else None,
            "recorded_total_seconds": float(data.get("total_vc_time_seconds", 0.0) or 0.0),
            "disconnect_deadline_ts": runtime_state.get("disconnect_deadline_ts"),
            "controls": {
                "mute": bool(is_muted),
                "deaf": bool(is_deafened),
                "stream": bool(is_streaming),
                "video": bool(is_camera_on),
                "mirror": bool(is_mirror_controls),
            },
            "automation": {
                "auto_reconnect": bool(is_auto_reconnect),
                "alt_auto_reconnect": bool(is_alt_auto_reconnect),
                "lock_channel": bool(is_lock_channel),
                "leave_when_alone": bool(is_leave_when_alone),
                "activity_alerts": bool(is_activity_alerts),
                "auto_follow": bool(is_auto_follow),
                "follow_target_id": str(follow_target_id or ""),
                "auto_view_stream": bool(is_auto_view_stream),
                "auto_view_target_id": str(auto_view_target_id or ""),
                "pacing": {
                    "join_min": float(pacing_join_min),
                    "join_max": float(pacing_join_max),
                    "anti_move": float(pacing_anti_move),
                    "reconnect_base": float(pacing_reconnect_base),
                },
                "timer_minutes": int(pending_timer_minutes or 0),
            },
            "soundboard": list(soundboard_cache) if (connected and soundboard_guild_id == str(getattr(getattr(cur, "guild", None), "id", ""))) else [],
            "slash": get_slash_response_settings(),
            "servers": servers,
            "selected_server_id": str(selected_server_id or ""),
            "selected_channel_id": str(selected_channel_id or ""),
            "channels": channels,
            "participants": part_rows,
            "presets": presets_list,
            "watchlist": {
                "ids": sorted(watchlist_ids),
                "last_sighting": last_watchlist_sighting,
            },
            "sniper": sniper_target,
            "bulk": dict(bulk_voice_state),
            "accounts": build_account_rows(),
            "dest": {
                "account_id": str(selected_token_id or ""),
                "guild_id": str(selected_token_guild_id or ""),
                "channel_id": str(selected_token_channel_id or ""),
                "servers": list(dest_servers_cache),
                "channels": list(dest_channels_cache),
                "hint": dest_hint_text,
            },
        }

    _ui_push_state = {"last": 0.0, "pending": False, "last_sig": ""}

    def _flush_dashboard_state(force=False):
        _ui_push_state["pending"] = False
        if runtime_state.get("closed"):
            return
        try:
            st = build_dashboard_state()
            sig = json.dumps(st, separators=(",", ":"), sort_keys=False)
            if not force and sig == _ui_push_state["last_sig"]:
                return
            _ui_push_state["last_sig"] = sig
            _ui_push_state["last"] = time.monotonic()
            nk_broadcast(VIEW_KEYS, {"type": "state", "data": st})
        except Exception as err:
            print(f"[VC Manager] UI sync error: {sanitize_log_text(err)}", type_="ERROR")

    async def _delayed_ui_flush(delay):
        await asyncio.sleep(delay)
        if _ui_push_state["pending"] and not runtime_state.get("closed"):
            _flush_dashboard_state()

    def push_dashboard_state(immediate=True, force=False):
        if runtime_state.get("closed"):
            return
        if immediate:
            _flush_dashboard_state(force=force)
            return
        now = time.monotonic()
        elapsed = now - _ui_push_state["last"]
        if not _ui_push_state["pending"]:
            _ui_push_state["pending"] = True
            wait_s = max(0.04, 0.09 - elapsed)
            safe_create_task(_delayed_ui_flush(wait_s))

    def update_all_ui(force=False):
        push_dashboard_state(immediate=True, force=force)

    def update_participants_table():
        push_dashboard_state(immediate=False)

    def update_token_table_rows():
        push_dashboard_state(immediate=False)

    def refresh_destination_account_items(preserve_selection=True):
        nonlocal selected_token_id
        if not preserve_selection:
            selected_token_id = None
        push_dashboard_state()

    def refresh_preset_items(select_name=None):
        push_dashboard_state()

    def update_watchlist_sniper_ui():
        push_dashboard_state()

    def get_saved_token_item(token_id):
        for saved_item in load_tokens().get("tokens", []):
            if isinstance(saved_item, dict) and str(saved_item.get("id") or "") == str(token_id or ""):
                return saved_item
        return None

    def resolve_token_join_destination(token_id):
        """Choose a destination for one managed account without sharing credentials."""
        token_id = str(token_id or "")
        token_data = load_tokens().get("tokens", [])
        saved_item = next(
            (item for item in token_data if isinstance(item, dict) and str(item.get("id") or "") == token_id),
            {},
        )
        guild_id = str(saved_item.get("preferred_guild_id") or "")
        channel_id = str(saved_item.get("preferred_channel_id") or "")
        if guild_id and channel_id:
            return guild_id, channel_id, "this account's saved destination"

        current = get_current_voice_channel()
        if current and getattr(current, "guild", None):
            return str(current.guild.id), str(current.id), "the primary VC Manager session"

        for other_id, other_client in token_clients.items():
            if (
                str(other_id) != token_id
                and other_client.is_in_vc
                and other_client.current_guild_id
                and other_client.current_channel_id
            ):
                return (
                    str(other_client.current_guild_id),
                    str(other_client.current_channel_id),
                    f"{other_client.name}'s active channel",
                )

        for item in token_data:
            if not isinstance(item, dict) or str(item.get("id") or "") == token_id:
                continue
            shared_guild_id = str(item.get("preferred_guild_id") or "")
            shared_channel_id = str(item.get("preferred_channel_id") or "")
            if shared_guild_id and shared_channel_id:
                shared_name = str(item.get("label") or item.get("name") or "another account")
                return shared_guild_id, shared_channel_id, f"{shared_name}'s saved destination"

        return "", "", ""

    # ==================== NIGHTYKIT POPUPS ====================

    POPUP_BASE_CSS = r"""
.p-card {
  width: min(620px, calc(100vw - 32px)); max-width: 100%; max-height: 85vh; display: flex; flex-direction: column; gap: 14px;
  padding: 20px; border-radius: 14px; background: var(--nk-card-bg, #0f131b); border: 1px solid var(--nk-card-border, rgba(255,255,255,0.11));
  box-shadow: 0 24px 64px rgba(0,0,0,0.65); color: #f1f5f9; font-family: Inter, system-ui, sans-serif;
  font-size: 13px; overflow: hidden; box-sizing: border-box;
}
.p-card *, .p-card *::before, .p-card *::after { box-sizing: border-box; }
.p-head { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
.p-title { font-size: 16px; font-weight: 700; margin: 0; }
.p-sub { font-size: 12px; color: #94a3b8; margin-top: 2px; }
.p-btn {
  padding: 6px 12px; border-radius: 8px; border: 1px solid rgba(255,255,255,0.14);
  background: rgba(255,255,255,0.06); color: #f1f5f9; font-size: 12px; font-weight: 600; cursor: pointer;
}
.p-btn:hover { background: rgba(255,255,255,0.12); }
.p-btn.danger { background: rgba(239,68,68,0.16); border-color: rgba(239,68,68,0.36); color: #fca5a5; }
.p-btn.primary { background: #006FEE; border-color: transparent; color: #fff; }
.p-body { overflow-y: auto; display: flex; flex-direction: column; gap: 12px; padding-right: 4px; }
.p-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px; }
.p-box { padding: 11px 13px; border-radius: 10px; background: rgba(255,255,255,0.035); border: 1px solid rgba(255,255,255,0.07); }
.p-lbl { font-size: 10.5px; text-transform: uppercase; letter-spacing: 0.05em; color: #64748b; font-weight: 600; }
.p-val { font-size: 14px; font-weight: 700; margin-top: 3px; word-break: break-word; }
@media (max-width: 560px) {
  .p-card { padding: 14px; max-height: 88dvh; }
  .p-head { flex-wrap: wrap; }
  .p-grid { grid-template-columns: 1fr; }
}
"""

    def open_channel_info_popup():
        cur = get_current_voice_channel()
        if not cur:
            tab.toast("Not connected", "Join a channel to view details.", "INFO")
            return
        rows, _ = get_channel_participant_entries(cur)
        limit = int(getattr(cur, "user_limit", 0) or 0)
        bitrate = f"{int((getattr(cur, 'bitrate', 64000) or 64000) / 1000)} kbps"
        region = str(getattr(cur, "rtc_region", "Automatic") or "Automatic").title()
        can_st = "Allowed" if can_set_voice_channel_status(cur) else "No permission"
        html = f"""
        <div class="p-card" style="width:min(480px,calc(100vw - 32px))">
          <div class="p-head">
            <div><h3 class="p-title">#{nk_esc(cur.name)}</h3><div class="p-sub">{nk_esc(cur.guild.name)}</div></div>
            <button type="button" class="p-btn" id="p-close">Close</button>
          </div>
          <div class="p-grid">
            <div class="p-box"><div class="p-lbl">Channel ID</div><div class="p-val" style="font-family:monospace;font-size:12.5px;">{nk_esc(cur.id)}</div></div>
            <div class="p-box"><div class="p-lbl">Occupancy</div><div class="p-val">{len(rows)} / {limit if limit > 0 else 'Unlimited'}</div></div>
            <div class="p-box"><div class="p-lbl">Bitrate</div><div class="p-val">{nk_esc(bitrate)}</div></div>
            <div class="p-box"><div class="p-lbl">RTC Region</div><div class="p-val">{nk_esc(region)}</div></div>
            <div class="p-box" style="grid-column:1/-1"><div class="p-lbl">Voice Channel Status Permission</div><div class="p-val">{nk_esc(can_st)}</div></div>
          </div>
        </div>
        """
        nk_popup("vc_channel_pop", html, css=POPUP_BASE_CSS, js="nk.$('#p-close').onclick=()=>nk.close();")

    def open_logs_popup(account_id=""):
        acct_id = str(account_id or "").strip()
        if not acct_id:
            sessions = get_primary_session_history(include_live=True)
            data = load_data()
            live_s = (datetime.now() - connection_start_time).total_seconds() if (connection_start_time and is_actually_connected()) else 0.0
            total_str = format_duration(float(data.get("total_vc_time_seconds", 0.0) or 0.0) + max(0.0, live_s))
            title_str = "Primary Voice Session Logs"

            def do_clear():
                d = load_data()
                d["sessions"] = []
                if save_data(d):
                    tab.toast("Logs cleared", "Cleared saved primary sessions.", "SUCCESS")
                    nk_close("vc_logs_pop")
                    push_dashboard_state()
        else:
            saved_item = get_saved_token_item(acct_id) or {}
            client = token_clients.get(acct_id)
            sessions = [dict(s) for s in saved_item.get("sessions", []) if isinstance(s, dict)]
            tot_sec = float(saved_item.get("total_vc_time_seconds", 0.0) or 0.0)
            if client and client.voice_session_started_at:
                live_s = max(0.0, (datetime.now() - client.voice_session_started_at).total_seconds())
                gn, cn = client._voice_target_names(client.voice_session_guild_id, client.voice_session_channel_id)
                sessions.append({
                    "guild_name": gn,
                    "channel_name": cn,
                    "start_time": client.voice_session_started_at.isoformat(),
                    "duration_seconds": live_s,
                    "reason": "Active",
                })
                tot_sec += live_s
            acct_name = (client.name if client else None) or saved_item.get("name") or "Managed Account"
            title_str = f"{acct_name} · Session Logs"
            total_str = format_duration(tot_sec)

            def do_clear():
                if update_saved_token(acct_id, sessions=[], total_vc_time_seconds=0.0):
                    tab.toast("Logs cleared", f"Cleared saved sessions for {acct_name}.", "SUCCESS")
                    nk_close("vc_logs_pop")

        payload_json = nk_safe_json(list(reversed(sessions)))
        html = f"""
        <div class="p-card">
          <div class="p-head">
            <div><h3 class="p-title">{nk_esc(title_str)}</h3><div class="p-sub">{len(sessions)} sessions · Total: {nk_esc(total_str)}</div></div>
            <div style="display:flex;gap:6px;">
              <button type="button" class="p-btn danger" data-nk-click="clear">Clear Logs</button>
              <button type="button" class="p-btn" id="p-close">Close</button>
            </div>
          </div>
          <div class="p-body" id="p-rows"></div>
        </div>
        """
        js = f"""
        nk.$('#p-close').onclick = () => nk.close();
        const rows = {payload_json};
        const host = nk.$('#p-rows');
        const fmt = s => {{
          s = Math.max(0, Math.floor(Number(s) || 0));
          const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = s % 60;
          return h > 0 ? `${{h}}h ${{m}}m ${{sec}}s` : (m > 0 ? `${{m}}m ${{sec}}s` : `${{sec}}s`);
        }};
        if (!rows.length) {{
          const d = document.createElement('div');
          d.style.cssText = 'padding:28px;text-align:center;color:#64748b;';
          d.textContent = 'No sessions recorded.';
          host.appendChild(d);
        }} else {{
          rows.forEach(r => {{
            const box = document.createElement('div');
            box.className = 'p-box';
            box.style.cssText = 'display:flex;align-items:center;justify-content:space-between;gap:12px;';
            const l = document.createElement('div');
            const t = document.createElement('div');
            t.style.cssText = 'font-weight:600;font-size:13px;';
            t.textContent = `#${{r.channel_name || 'voice'}} · ${{r.guild_name || 'Server'}}`;
            const dt = r.start_time ? new Date(r.start_time).toLocaleString() : 'Unknown time';
            const sub = document.createElement('div');
            sub.style.cssText = 'font-size:11px;color:#94a3b8;margin-top:2px;';
            sub.textContent = `${{dt}} · ${{r.reason || 'Left'}}`;
            l.append(t, sub);
            const dur = document.createElement('span');
            dur.style.cssText = 'font-family:monospace;font-weight:700;font-size:12.5px;color:#60a5fa;white-space:nowrap;';
            dur.textContent = fmt(r.duration_seconds);
            box.append(l, dur);
            host.appendChild(box);
          }});
        }}
        """
        nk_popup("vc_logs_pop", html, css=POPUP_BASE_CSS, js=js, on={"clear": do_clear})

    def nk_export_history(fmt):
        fmt_clean = str(fmt or "json").strip().lower()
        if fmt_clean not in ("json", "csv"):
            return {"ok": False, "message": "Unsupported export format."}
        try:
            export_dir = VC_DATA_PATH.parent
            export_dir.mkdir(parents=True, exist_ok=True)
            ts = datetime.now().strftime("%Y%m%d-%H%M%S")
            sessions = get_primary_session_history(include_live=True)
            analytics = compute_voice_analytics()
            if fmt_clean == "json":
                out_path = export_dir / f"vc_manager_export_{ts}.json"
                payload = {
                    "exported_at": datetime.now().isoformat(),
                    "version": SCRIPT_VERSION,
                    "analytics": analytics,
                    "sessions": sessions,
                }
                with open_json_for_write(out_path) as f:
                    json.dump(payload, f, indent=2)
            else:
                def _csv_safe(val):
                    s = str(val or "").replace("\r", " ").replace("\n", " ")
                    if s.startswith("\t") or s.lstrip(" \t\v\f").startswith(("=", "+", "-", "@", "|", "%")):
                        return "'" + s
                    return s
                out_path = export_dir / f"vc_manager_export_{ts}.csv"
                with open_json_for_write(out_path) as f:
                    writer = csv.writer(f, lineterminator="\n")
                    writer.writerow(["start_time", "end_time", "duration_seconds", "guild_name", "channel_name", "reason"])
                    for s in sessions:
                        if not isinstance(s, dict):
                            continue
                        try:
                            dur_f = float(s.get("duration_seconds", 0) or 0)
                            if not math.isfinite(dur_f) or dur_f < 0:
                                dur_f = 0.0
                        except (TypeError, ValueError):
                            dur_f = 0.0
                        writer.writerow([
                            _csv_safe(s.get("start_time") or ""),
                            _csv_safe(s.get("end_time") or ""),
                            round(dur_f, 2),
                            _csv_safe(s.get("guild_name") or ""),
                            _csv_safe(s.get("channel_name") or ""),
                            _csv_safe(s.get("reason") or ""),
                        ])
            tab.toast("Export Saved", f"Saved {out_path.name} in scripts/json/.", "SUCCESS")
            return {"ok": True, "message": f"Saved {out_path.name} in scripts/json/."}
        except Exception as err:
            print(f"[VC Manager] History export failed: {sanitize_log_text(err)}", type_="ERROR")
            return {"ok": False, "message": "Could not write export file. Check folder permissions."}

    def open_analytics_popup():
        stats = compute_voice_analytics()
        stats_json = nk_safe_json(stats)
        css = POPUP_BASE_CSS + r"""
        .an-kpis { display: grid; grid-template-columns: repeat(4, minmax(0,1fr)); gap: 8px; }
        .an-hours { display: grid; grid-template-columns: repeat(24, minmax(0,1fr)); gap: 3px; align-items: end; height: 68px; padding-top: 8px; }
        .an-days { display: grid; grid-template-columns: repeat(7, minmax(0,1fr)); gap: 6px; align-items: end; height: 68px; padding-top: 8px; }
        .an-day-col { display: flex; flex-direction: column; align-items: center; gap: 4px; height: 100%; justify-content: flex-end; }
        .an-bar { background: #006FEE; border-radius: 3px 3px 0 0; min-height: 3px; opacity: 0.85; width: 100%; }
        .an-bar.day { background: #10b981; }
        .an-bar:hover { opacity: 1; }
        .an-day-lbl { font-size: 10px; color: #64748b; font-family: monospace; }
        .an-row { display: flex; flex-direction: column; gap: 4px; margin-top: 7px; }
        .an-top { display: flex; justify-content: space-between; font-size: 12px; gap: 8px; }
        .an-track { height: 5px; border-radius: 99px; background: rgba(255,255,255,0.08); overflow: hidden; }
        .an-fill { height: 100%; border-radius: 99px; background: #006FEE; }
        @media (max-width: 560px) { .an-kpis { grid-template-columns: repeat(2, minmax(0,1fr)); } }
        """
        html = """
        <div class="p-card">
          <div class="p-head">
            <div><h3 class="p-title">Voice Analytics</h3><div class="p-sub" id="an-sub"></div></div>
            <div style="display:flex;gap:6px;flex-wrap:wrap;">
              <button type="button" class="p-btn" id="an-exp-csv">Export CSV</button>
              <button type="button" class="p-btn" id="an-exp-json">Export JSON</button>
              <button type="button" class="p-btn" id="p-close">Close</button>
            </div>
          </div>
          <div class="p-body">
            <div id="an-exp-msg" style="font-size:12px;color:#4ade80;" hidden></div>
            <div class="an-kpis" id="an-kpis"></div>
            <div class="p-grid">
              <div class="p-box">
                <div class="p-lbl">7-Day Activity</div>
                <div class="an-days" id="an-days"></div>
              </div>
              <div class="p-box">
                <div class="p-lbl">24-Hour Activity Distribution</div>
                <div class="an-hours" id="an-hours"></div>
                <div style="display:flex;justify-content:space-between;font-size:10px;color:#64748b;font-family:monospace;margin-top:4px;">
                  <span>00:00</span><span>06:00</span><span>12:00</span><span>18:00</span><span>23:00</span>
                </div>
              </div>
            </div>
            <div class="p-grid">
              <div class="p-box"><div class="p-lbl">Top Servers</div><div id="an-srvs"></div></div>
              <div class="p-box"><div class="p-lbl">Top Channels</div><div id="an-chs"></div></div>
            </div>
            <div class="p-box"><div class="p-lbl">Top Shared-VC Friends</div><div id="an-fr"></div></div>
          </div>
        </div>
        """
        js = f"""
        nk.$('#p-close').onclick = () => nk.close();
        const doExport = async fmt => {{
          const msg = nk.$('#an-exp-msg');
          const res = await nk.call('export_history', fmt);
          if (msg && res) {{
            msg.hidden = false;
            msg.style.color = res.ok ? '#4ade80' : '#fca5a5';
            msg.textContent = res.message || '';
          }}
        }};
        nk.$('#an-exp-csv').onclick = () => doExport('csv');
        nk.$('#an-exp-json').onclick = () => doExport('json');
        const st = {stats_json};
        const fmt = s => {{
          s = Math.max(0, Math.floor(Number(s) || 0));
          const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = s % 60;
          return h > 0 ? `${{h}}h ${{m}}m` : (m > 0 ? `${{m}}m ${{sec}}s` : `${{sec}}s`);
        }};
        nk.$('#an-sub').textContent = `${{st.session_count || 0}} sessions · Peak hour: ${{st.peak_hour_label || '-'}}`;
        [['Total Time', fmt(st.total_seconds)], ['Sessions', String(st.session_count || 0)], ['Longest', fmt(st.longest_seconds)], ['Average', fmt(st.average_seconds)]].forEach(([l, v]) => {{
          const b = document.createElement('div'); b.className = 'p-box';
          const d1 = document.createElement('div'); d1.className = 'p-lbl'; d1.textContent = l;
          const d2 = document.createElement('div'); d2.className = 'p-val'; d2.textContent = v;
          b.append(d1, d2); nk.$('#an-kpis').appendChild(b);
        }});
        const days = Array.isArray(st.days) ? st.days : [];
        const maxD = Math.max(1, ...days.map(d => Number(d.seconds) || 0));
        days.forEach(d => {{
          const col = document.createElement('div'); col.className = 'an-day-col';
          const bar = document.createElement('div'); bar.className = 'an-bar day';
          bar.style.height = Math.max(6, Math.round(((Number(d.seconds) || 0) / maxD) * 76)) + '%';
          bar.title = `${{d.date}} · ${{fmt(d.seconds)}}`;
          const lbl = document.createElement('span'); lbl.className = 'an-day-lbl'; lbl.textContent = d.label || '';
          col.append(bar, lbl); nk.$('#an-days').appendChild(col);
        }});
        const hrs = Array.isArray(st.hours) ? st.hours : new Array(24).fill(0);
        const maxH = Math.max(1, ...hrs);
        hrs.forEach((sec, hr) => {{
          const bar = document.createElement('div'); bar.className = 'an-bar';
          bar.style.height = Math.max(5, Math.round((sec / maxH) * 100)) + '%';
          bar.title = `${{String(hr).padStart(2, '0')}}:00 · ${{fmt(sec)}}`;
          nk.$('#an-hours').appendChild(bar);
        }});
        const drawList = (sel, items, color) => {{
          const host = nk.$(sel);
          if (!items || !items.length) {{
            const e = document.createElement('div'); e.style.cssText = 'font-size:12px;color:#64748b;margin-top:6px;'; e.textContent = 'No data.'; host.appendChild(e); return;
          }}
          const mx = Math.max(1, ...items.map(i => Number(i.seconds) || 0));
          items.forEach(i => {{
            const r = document.createElement('div'); r.className = 'an-row';
            const top = document.createElement('div'); top.className = 'an-top';
            const n = document.createElement('span'); n.style.cssText = 'font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;'; n.textContent = i.label;
            const v = document.createElement('span'); v.style.cssText = 'font-family:monospace;color:#94a3b8;flex:0 0 auto;'; v.textContent = fmt(i.seconds);
            top.append(n, v);
            const tr = document.createElement('div'); tr.className = 'an-track';
            const fl = document.createElement('div'); fl.className = 'an-fill'; fl.style.background = color;
            fl.style.width = Math.max(4, Math.round(((Number(i.seconds) || 0) / mx) * 100)) + '%';
            tr.appendChild(fl); r.append(top, tr); host.appendChild(r);
          }});
        }};
        drawList('#an-srvs', st.top_servers, '#3b82f6');
        drawList('#an-chs', st.top_channels, '#10b981');
        drawList('#an-fr', st.top_friends, '#a855f7');
        """
        nk_popup("vc_analytics_pop", html, css=css, js=js, on={"export_history": nk_export_history})

    def profile_asset_url(asset, size=None):
        if not asset:
            return ""
        candidate = asset
        try:
            if size and hasattr(candidate, "with_size"):
                candidate = candidate.with_size(size)
        except Exception:
            pass
        return safe_discord_asset_url(getattr(candidate, "url", candidate))

    def profile_color(value, fallback="#3b82f6"):
        if value is None:
            return fallback
        raw = getattr(value, "value", value)
        try:
            return f"#{int(raw) & 0xFFFFFF:06x}"
        except (TypeError, ValueError):
            text = str(raw).strip()
            if re.fullmatch(r"#[0-9a-fA-F]{6}", text):
                return text
        return fallback

    def metadata_value(*metadata_items, attribute):
        for metadata in metadata_items:
            value = getattr(metadata, attribute, None) if metadata else None
            if value not in (None, "", [], ()):
                return value
        return None

    async def resolve_profile_effect_asset(effect_id):
        effect_id = str(effect_id or "").strip()
        if not effect_id:
            return ""
        cache = runtime_state.setdefault("profile_effect_assets", {})
        if effect_id in cache:
            return cache[effect_id]

        route_type = getattr(getattr(discord_api, "http", None), "Route", None)
        http_client = getattr(bot, "http", None)
        if route_type is None or http_client is None:
            cache[effect_id] = ""
            return ""

        def matching_entry(node):
            if isinstance(node, dict):
                identifiers = {str(node.get(key) or "") for key in ("id", "effect_id", "sku_id", "skuId")}
                if effect_id in identifiers:
                    return node
                for val in node.values():
                    found = matching_entry(val)
                    if found is not None:
                        return found
            elif isinstance(node, list):
                for val in node:
                    found = matching_entry(val)
                    if found is not None:
                        return found
            return None

        def asset_urls(node, key_hint=""):
            found = []
            if isinstance(node, dict):
                for k, v in node.items():
                    found.extend(asset_urls(v, str(k)))
            elif isinstance(node, list):
                for v in node:
                    found.extend(asset_urls(v, key_hint))
            elif isinstance(node, str) and node.startswith("https://"):
                safe_u = safe_discord_asset_url(node)
                if safe_u:
                    prio = {"src": 0, "reducedmotionsrc": 1, "reduced_motion_src": 1, "thumbnailpreviewsrc": 2}.get(
                        key_hint.replace("-", "").lower(), 9
                    )
                    found.append((prio, safe_u))
            return found

        try:
            payload = await http_client.request(route_type("GET", "/user-profile-effects"))
            entry = matching_entry(payload)
            urls = sorted(asset_urls(entry)) if entry is not None else []
            asset = urls[0][1] if urls else ""
        except Exception:
            asset = ""
        if len(cache) >= 200:
            cache.clear()
        cache[effect_id] = asset
        return asset

    async def open_participant_profile(user_id):
        cur = get_current_voice_channel()
        if not cur:
            tab.toast("Profile unavailable", "Connect through VC Manager first.", "INFO")
            return
        try:
            user_id_int = int(str(user_id))
        except (TypeError, ValueError):
            return
        if str(user_id_int) in participant_profile_requests:
            return
        participant_profile_requests.add(str(user_id_int))
        try:
            guild = getattr(cur, "guild", None)
            member = guild.get_member(user_id_int) if guild else None
            if member is None:
                member = next((m for m in getattr(cur, "members", []) if getattr(m, "id", None) == user_id_int), None)
            if member is None and hasattr(bot, "get_user"):
                member = bot.get_user(user_id_int)
            if member is None and hasattr(bot, "fetch_user"):
                try:
                    member = await bot.fetch_user(user_id_int)
                except Exception:
                    member = None
            if member is None:
                tab.toast("Profile unavailable", "Could not resolve that user from Discord cache.", "INFO")
                return

            vs = getattr(member, "voice", None)
            if vs is None and guild:
                v_map = getattr(guild, "_voice_states", {})
                vs = v_map.get(user_id_int) or v_map.get(str(user_id_int))
            state_names = []
            if vs:
                if getattr(vs, "self_mute", False) or getattr(vs, "mute", False):
                    state_names.append("Mute")
                if getattr(vs, "self_deaf", False) or getattr(vs, "deaf", False):
                    state_names.append("Deaf")
                if getattr(vs, "self_stream", False) or getattr(vs, "streaming", False):
                    state_names.append("Stream")
                if getattr(vs, "self_video", False):
                    state_names.append("Camera")

            roles = [
                str(getattr(r, "name", "")).strip()
                for r in reversed(list(getattr(member, "roles", []) or []))
                if str(getattr(r, "name", "")).strip() and not (r.is_default() if callable(getattr(r, "is_default", None)) else False)
            ][:30]
            shared = get_participant_session_history(member.id)
            shared_total = sum(max(0.0, float(s.get("duration_seconds", 0) or 0)) for s in shared if isinstance(s, dict))
            uname = str(getattr(member, "name", "User"))
            disc = str(getattr(member, "discriminator", "0") or "0")
            clan_obj = getattr(member, "clan", None) or getattr(member, "primary_guild", None)
            clan_tag = str(getattr(clan_obj, "tag", "") or "").strip() if clan_obj else ""
            avatar = getattr(member, "display_avatar", None)
            decoration = getattr(member, "avatar_decoration", None)

            prof_cache = runtime_state.setdefault("participant_profile_cache", {})
            cache_key = (str(getattr(guild, "id", "")), str(member.id))
            cached_entry = prof_cache.get(cache_key)
            cached_rich = cached_entry[1] if (cached_entry and (time.monotonic() - cached_entry[0]) < 300.0) else None

            eligible_view_alts = [
                c for c in token_clients.values()
                if c.is_in_vc
                and str(c.current_channel_id or "") == str(cur.id)
                and str(c.user_id or "") != str(member.id)
            ]
            pdata = {
                "user_id": str(member.id),
                "display_name": str(getattr(member, "display_name", getattr(member, "global_name", uname))),
                "clan_tag": (cached_rich or {}).get("clan_tag", clan_tag),
                "username_line": f"@{uname}" + (f"#{disc}" if disc != "0" else ""),
                "avatar_url": (cached_rich or {}).get("avatar_url") or profile_asset_url(avatar, 256),
                "decoration_url": (cached_rich or {}).get("decoration_url") or profile_asset_url(decoration, 256),
                "banner_url": (cached_rich or {}).get("banner_url", ""),
                "accent_color": (cached_rich or {}).get("accent_color") or profile_color(getattr(member, "color", None)),
                "effect_url": (cached_rich or {}).get("effect_url", ""),
                "bio": (cached_rich or {}).get("bio", ""),
                "pronouns": (cached_rich or {}).get("pronouns", ""),
                "badges": (cached_rich or {}).get("badges", []),
                "roles": roles,
                "connections": (cached_rich or {}).get("connections", []),
                "voice_state": " | ".join(state_names) if state_names else "Active",
                "is_streaming": "Stream" in state_names,
                "alts_watching": bool(eligible_view_alts) and all(
                    str(c.watching_streamer_id or "") == str(member.id)
                    for c in eligible_view_alts
                ),
                "created_at": getattr(member, "created_at", None).strftime("%b %d, %Y") if getattr(member, "created_at", None) else "-",
                "joined_at": getattr(member, "joined_at", None).strftime("%b %d, %Y") if getattr(member, "joined_at", None) else "-",
                "shared_count": len(shared),
                "shared_total": format_duration(shared_total),
                "loading": cached_rich is None and callable(getattr(member, "profile", None)),
            }
            p_json = nk_safe_json(pdata)
            p_css = POPUP_BASE_CSS + r"""
            .pr-card { width: min(500px, calc(100vw - 32px)); max-width: 100%; max-height: 86vh; border-radius: 16px; background: var(--nk-card-bg, #0f131b); border: 1px solid var(--nk-card-border, rgba(255,255,255,0.12)); overflow: hidden; display: flex; flex-direction: column; position: relative; color: #f1f5f9; font-family: Inter, system-ui, sans-serif; }
            .pr-fx { position: absolute; inset: 0; width: 100%; height: 100%; object-fit: cover; pointer-events: none; z-index: 4; opacity: 0.88; }
            .pr-banner { height: 118px; background: var(--accent, #3b82f6); background-size: cover; background-position: center; position: relative; flex: 0 0 auto; }
            .pr-close { position: absolute; top: 10px; right: 10px; z-index: 6; background: rgba(0,0,0,0.55); border: 1px solid rgba(255,255,255,0.18); color: #fff; border-radius: 8px; padding: 5px 10px; font-size: 12px; font-weight: 600; cursor: pointer; }
            .pr-av-wrap { position: relative; width: 82px; height: 82px; margin: -42px 0 0 18px; flex: 0 0 auto; z-index: 3; }
            .pr-av { width: 82px; height: 82px; border-radius: 50%; border: 5px solid #13151d; object-fit: cover; background: #1e2230; }
            .pr-dec { position: absolute; inset: -6px; width: 94px; height: 94px; pointer-events: none; }
            .pr-body { padding: 10px 18px 18px; overflow-y: auto; display: flex; flex-direction: column; gap: 12px; position: relative; z-index: 3; }
            .pr-chips { display: flex; flex-wrap: wrap; gap: 5px; }
            .pr-chip { font-size: 11px; padding: 3px 8px; border-radius: 6px; background: rgba(255,255,255,0.06); border: 1px solid rgba(255,255,255,0.09); }
            .pr-clan { font-size: 11px; font-weight: 600; padding: 2px 7px; border-radius: 6px; background: rgba(255,255,255,0.08); border: 1px solid rgba(255,255,255,0.14); color: #e2e8f0; vertical-align: middle; margin-left: 6px; }
            .pr-badges { display: flex; gap: 5px; flex-wrap: wrap; align-items: center; margin-top: 4px; }
            .pr-badges img { width: 20px; height: 20px; }
            .pr-emoji { width: 18px; height: 18px; vertical-align: text-bottom; object-fit: contain; }
            .pr-spoil { background: #262b38; color: transparent; border-radius: 4px; padding: 0 4px; cursor: pointer; transition: color 0.14s ease, background 0.14s ease; }
            .pr-spoil.rev { color: inherit; background: rgba(255,255,255,0.08); }
            .pr-bio-code { font-family: ui-monospace, SFMono-Regular, monospace; font-size: 11.5px; padding: 1px 5px; border-radius: 4px; background: rgba(0,0,0,0.38); }
            .pr-top-row { display: flex; justify-content: space-between; align-items: flex-end; gap: 8px; flex-wrap: wrap; padding-right: 18px; position: relative; z-index: 5; }
            .pr-acts { display: flex; gap: 6px; padding-bottom: 4px; flex-wrap: wrap; }
            @media (max-width: 480px) {
              .pr-card { max-height: 88dvh; }
              .pr-top-row { padding: 0 14px; }
              .pr-av-wrap { margin: -36px 0 0 0; width: 72px; height: 72px; }
              .pr-av { width: 72px; height: 72px; }
              .pr-dec { width: 84px; height: 84px; }
              .pr-body { padding: 10px 14px 14px; }
            }
            """
            p_html = """
            <div class="pr-card" id="pr-root">
              <div class="pr-banner" id="pr-banner"><button type="button" class="pr-close" id="pr-close">Close</button></div>
              <div class="pr-top-row">
                <div class="pr-av-wrap"><img class="pr-av" id="pr-av" alt="" /><img class="pr-dec" id="pr-dec" hidden alt="" /></div>
                <div class="pr-acts">
                  <button type="button" class="p-btn primary" id="pr-view" hidden>Alts View</button>
                  <button type="button" class="p-btn primary" id="pr-follow">Follow</button>
                  <button type="button" class="p-btn" id="pr-watch">Watch</button>
                  <button type="button" class="p-btn" id="pr-copy">Copy ID</button>
                </div>
              </div>
              <div class="pr-body">
                <div>
                  <div style="font-size:18px;font-weight:700;display:flex;align-items:center;flex-wrap:wrap;" id="pr-dname"></div>
                  <div style="font-size:12.5px;color:#94a3b8;" id="pr-uname"></div>
                  <div class="pr-badges" id="pr-badges"></div>
                </div>
                <div class="p-box" id="pr-bio-box" hidden><div class="p-lbl">About Me</div><div id="pr-bio" style="margin-top:5px;font-size:12.5px;line-height:1.45;white-space:pre-wrap;word-break:break-word;"></div></div>
                <div class="p-grid">
                  <div class="p-box"><div class="p-lbl">Voice State</div><div class="p-val" style="font-size:12.5px;" id="pr-vs"></div></div>
                  <div class="p-box"><div class="p-lbl">Shared VC Time</div><div class="p-val" style="font-size:12.5px;" id="pr-shared"></div></div>
                  <div class="p-box"><div class="p-lbl">Created</div><div class="p-val" style="font-size:12.5px;" id="pr-created"></div></div>
                  <div class="p-box"><div class="p-lbl">Joined Server</div><div class="p-val" style="font-size:12.5px;" id="pr-joined"></div></div>
                </div>
                <div class="p-box" id="pr-roles-box" hidden><div class="p-lbl" style="margin-bottom:6px;">Roles</div><div class="pr-chips" id="pr-roles"></div></div>
                <div class="p-box" id="pr-conn-box" hidden><div class="p-lbl" style="margin-bottom:6px;">Connections</div><div class="pr-chips" id="pr-conns"></div></div>
              </div>
            </div>
            """
            p_js = f"""
            const p = {p_json};
            const escH = s => String(s || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
            const fmtBio = raw => {{
              let h = escH(raw);
              h = h.replace(/&lt;(a?):([A-Za-z0-9_~]+):(\\d{{15,22}})&gt;/g, (_, anim, nm, id) => {{
                const ext = anim === 'a' ? 'gif' : 'webp';
                return `<img class="pr-emoji" src="https://cdn.discordapp.com/emojis/${{id}}.${{ext}}?size=48" alt=":${{nm}}:" title=":${{nm}}:" />`;
              }});
              h = h.replace(/`([^`\\n]+)`/g, '<code class="pr-bio-code">$1</code>');
              h = h.replace(/\\*\\*([^*\\n]+)\\*\\*/g, '<strong>$1</strong>');
              h = h.replace(/\\|\\|([^|\\n]+)\\|\\|/g, '<span class="pr-spoil" data-spoil="1">$1</span>');
              return h;
            }};
            nk.$('#pr-close').onclick = () => nk.close();
            nk.$('#pr-root').style.setProperty('--accent', p.accent_color || '#3b82f6');
            if (p.banner_url) nk.$('#pr-banner').style.backgroundImage = `url(${{JSON.stringify(p.banner_url)}})`;
            if (p.effect_url) {{
              const cleanFx = p.effect_url.split('?')[0].toLowerCase();
              const fxEl = (cleanFx.endsWith('.webm') || cleanFx.endsWith('.mp4')) ? document.createElement('video') : document.createElement('img');
              fxEl.className = 'pr-fx';
              fxEl.src = p.effect_url;
              if (fxEl.tagName === 'VIDEO') {{ fxEl.autoplay = true; fxEl.loop = true; fxEl.muted = true; fxEl.playsInline = true; }}
              nk.$('#pr-root').appendChild(fxEl);
            }}
            nk.$('#pr-av').src = p.avatar_url || 'https://cdn.discordapp.com/embed/avatars/0.png';
            if (p.decoration_url) {{ nk.$('#pr-dec').src = p.decoration_url; nk.$('#pr-dec').hidden = false; }}
            const dn = nk.$('#pr-dname');
            dn.textContent = p.display_name;
            if (p.clan_tag) {{
              const tg = document.createElement('span'); tg.className = 'pr-clan'; tg.textContent = p.clan_tag; dn.appendChild(tg);
            }}
            nk.$('#pr-uname').textContent = p.username_line + (p.pronouns ? ' · ' + p.pronouns : '');
            (p.badges || []).forEach(b => {{ const i = document.createElement('img'); i.src = b.url; i.title = b.description; nk.$('#pr-badges').appendChild(i); }});
            if (p.bio) {{
              const bb = nk.$('#pr-bio');
              nk.$('#pr-bio-box').hidden = false;
              bb.innerHTML = fmtBio(p.bio);
              bb.onclick = e => {{ const sp = e.target.closest('[data-spoil]'); if (sp) sp.classList.toggle('rev'); }};
            }}
            nk.$('#pr-vs').textContent = p.voice_state;
            nk.$('#pr-shared').textContent = `${{p.shared_count}} session(s) · ${{p.shared_total}}`;
            nk.$('#pr-created').textContent = p.created_at;
            nk.$('#pr-joined').textContent = p.joined_at;
            if (p.roles && p.roles.length) {{
              nk.$('#pr-roles-box').hidden = false;
              p.roles.forEach(r => {{ const s = document.createElement('span'); s.className = 'pr-chip'; s.textContent = r; nk.$('#pr-roles').appendChild(s); }});
            }}
            if (p.connections && p.connections.length) {{
              nk.$('#pr-conn-box').hidden = false;
              p.connections.forEach(c => {{ const s = document.createElement('span'); s.className = 'pr-chip'; s.textContent = c; nk.$('#pr-conns').appendChild(s); }});
            }}
            const applyRich = r => {{
              if (!r) return;
              if (r.accent_color) nk.$('#pr-root').style.setProperty('--accent', r.accent_color);
              if (r.avatar_url) nk.$('#pr-av').src = r.avatar_url;
              if (r.banner_url) nk.$('#pr-banner').style.backgroundImage = `url(${{JSON.stringify(r.banner_url)}})`;
              if (r.decoration_url) {{ nk.$('#pr-dec').src = r.decoration_url; nk.$('#pr-dec').hidden = false; }}
              if (r.effect_url && !nk.$('.pr-fx')) {{
                const cleanFx = r.effect_url.split('?')[0].toLowerCase();
                const fxEl = (cleanFx.endsWith('.webm') || cleanFx.endsWith('.mp4')) ? document.createElement('video') : document.createElement('img');
                fxEl.className = 'pr-fx'; fxEl.src = r.effect_url;
                if (fxEl.tagName === 'VIDEO') {{ fxEl.autoplay = true; fxEl.loop = true; fxEl.muted = true; fxEl.playsInline = true; }}
                nk.$('#pr-root').appendChild(fxEl);
              }}
              if (r.pronouns) nk.$('#pr-uname').textContent = p.username_line + ' · ' + r.pronouns;
              if (r.clan_tag && !nk.$('.pr-clan')) {{
                const tg = document.createElement('span'); tg.className = 'pr-clan'; tg.textContent = r.clan_tag; nk.$('#pr-dname').appendChild(tg);
              }}
              if (r.badges && r.badges.length) {{
                const bg = nk.$('#pr-badges'); bg.innerHTML = '';
                r.badges.forEach(b => {{ const i = document.createElement('img'); i.src = b.url; i.title = b.description; bg.appendChild(i); }});
              }}
              if (r.bio) {{
                const bb = nk.$('#pr-bio'); delete nk.$('#pr-bio-box').dataset.ld; nk.$('#pr-bio-box').hidden = false; bb.innerHTML = fmtBio(r.bio);
                bb.onclick = e => {{ const sp = e.target.closest('[data-spoil]'); if (sp) sp.classList.toggle('rev'); }};
              }} else if (nk.$('#pr-bio-box').dataset.ld) {{
                delete nk.$('#pr-bio-box').dataset.ld;
                nk.$('#pr-bio-box').hidden = true;
              }}
              if (r.connections && r.connections.length) {{
                const ch = nk.$('#pr-conns'); ch.innerHTML = ''; nk.$('#pr-conn-box').hidden = false;
                r.connections.forEach(c => {{ const s = document.createElement('span'); s.className = 'pr-chip'; s.textContent = c; ch.appendChild(s); }});
              }}
            }};
            if (p.loading && !p.bio) {{
              nk.$('#pr-bio-box').hidden = false;
              nk.$('#pr-bio-box').dataset.ld = '1';
              nk.$('#pr-bio').textContent = 'Loading profile details...';
            }}
            nk.on(m => {{ if (m && m.type === 'hydrate' && m.user_id === p.user_id) applyRich(m.data); }});
            if (p.is_streaming) {{
              const vb = nk.$('#pr-view');
              vb.hidden = false;
              vb.textContent = p.alts_watching ? 'Stop Alts' : 'Alts View';
              vb.onclick = () => {{ nk.call('alts_view_stream', p.user_id); nk.close(); }};
            }}
            nk.$('#pr-follow').onclick = () => {{ nk.call('follow', p.user_id); nk.close(); }};
            nk.$('#pr-watch').onclick = () => {{ nk.call('watch', p.user_id); nk.close(); }};
            nk.$('#pr-copy').onclick = function() {{
              if (navigator.clipboard && window.isSecureContext) {{
                navigator.clipboard.writeText(p.user_id).catch(() => window.prompt('Copy User ID:', p.user_id));
              }} else {{
                window.prompt('Copy User ID:', p.user_id);
              }}
              this.textContent = 'Copied';
            }};
            """
            nk_popup(
                "vc_profile_pop",
                p_html,
                css=p_css,
                js=p_js,
                on={
                    "follow": nk_quick_follow,
                    "watch": nk_watch_add,
                    "alts_view_stream": nk_alts_view_stream,
                },
            )

            # Hydrate full profile details in the background so popup opens in 0ms
            hydrate_inflight = runtime_state.setdefault("profile_hydrate_inflight", set())
            if cached_rich is None and callable(getattr(member, "profile", None)) and cache_key not in hydrate_inflight:
                hydrate_inflight.add(cache_key)

                async def hydrate_profile():
                    try:
                        full_profile = None
                        try:
                            try:
                                full_profile = await member.profile(with_mutual_guilds=False, with_mutual_friends_count=False, with_mutual_friends=False)
                            except TypeError:
                                full_profile = await member.profile()
                        except Exception:
                            full_profile = None
                        if not full_profile:
                            nk_send("vc_profile_pop", {"type": "hydrate", "user_id": str(member.id), "data": {"bio": ""}})
                            return
                        gmeta = getattr(full_profile, "metadata", None)
                        smeta = getattr(full_profile, "guild_metadata", None)
                        bio_v = metadata_value(smeta, gmeta, attribute="bio") or getattr(full_profile, "display_bio", None) or getattr(full_profile, "bio", None) or ""
                        pron_v = metadata_value(smeta, gmeta, attribute="pronouns") or getattr(full_profile, "pronouns", None) or ""
                        ban_v = metadata_value(smeta, gmeta, attribute="banner") or getattr(full_profile, "banner", None)
                        eff_id = metadata_value(smeta, gmeta, attribute="effect_id") or getattr(full_profile, "effect_id", None)
                        acc_v = metadata_value(smeta, gmeta, attribute="accent_color") or getattr(full_profile, "accent_color", None)
                        dec_v = getattr(full_profile, "avatar_decoration", None)
                        clan_v = getattr(full_profile, "clan", None) or getattr(full_profile, "primary_guild", None)
                        badges_v = []
                        for b in list(getattr(full_profile, "badges", []) or []):
                            u = profile_asset_url(getattr(b, "url", None))
                            if u:
                                badges_v.append({"url": u, "description": str(getattr(b, "description", "Badge") or "Badge")})
                        conns_v = []
                        for conn in list(getattr(full_profile, "connections", []) or []):
                            cname = str(getattr(conn, "name", "") or "").strip()
                            ctype = getattr(conn, "type", "")
                            ctype = str(getattr(ctype, "name", ctype) or "").strip().title()
                            lbl = " · ".join(x for x in (ctype, cname) if x)
                            if lbl:
                                conns_v.append(lbl)
                        eff_url = await resolve_profile_effect_asset(eff_id) if eff_id else ""
                        rich = {
                            "clan_tag": str(getattr(clan_v, "tag", "") or "").strip() if clan_v else clan_tag,
                            "avatar_url": profile_asset_url(getattr(full_profile, "display_avatar", None), 256),
                            "decoration_url": profile_asset_url(dec_v, 256),
                            "banner_url": profile_asset_url(ban_v, 1024),
                            "accent_color": profile_color(acc_v) if acc_v is not None else "",
                            "effect_url": safe_discord_asset_url(eff_url),
                            "bio": str(bio_v),
                            "pronouns": str(pron_v),
                            "badges": badges_v,
                            "connections": conns_v[:16],
                        }
                        if len(prof_cache) > 100:
                            prof_cache.clear()
                        prof_cache[cache_key] = (time.monotonic(), rich)
                        nk_send("vc_profile_pop", {"type": "hydrate", "user_id": str(member.id), "data": rich})
                    except Exception:
                        nk_send("vc_profile_pop", {"type": "hydrate", "user_id": str(member.id), "data": {"bio": ""}})
                    finally:
                        hydrate_inflight.discard(cache_key)

                safe_create_task(hydrate_profile())
        finally:
            participant_profile_requests.discard(str(user_id_int))

    # ==================== NIGHTYKIT ACTION HANDLERS ====================

    async def resolve_join_channel(payload):
        payload = payload if isinstance(payload, dict) else {}
        direct_raw = str(payload.get("direct") or "").strip()
        ch_id = extract_channel_id(direct_raw) if direct_raw else str(payload.get("channel_id") or selected_channel_id or "").strip()
        if not ch_id or not ch_id.isdigit():
            tab.toast("Invalid channel", "Select a voice channel or paste a valid channel ID / URL.", "ERROR")
            return None, None, None
        ch_int = int(ch_id)
        ch = bot.get_channel(ch_int)
        if not is_voice_channel(ch):
            for g in getattr(bot, "guilds", []):
                cand = g.get_channel(ch_int)
                if is_voice_channel(cand):
                    ch = cand
                    break
        if not is_voice_channel(ch):
            try:
                cand = await bot.fetch_channel(ch_int)
                if is_voice_channel(cand):
                    ch = cand
            except Exception:
                ch = None
        if is_voice_channel(ch):
            return str(ch.guild.id), str(ch.id), str(ch.name)
        fallback_gid = str(payload.get("guild_id") or selected_server_id or "").strip()
        if fallback_gid.isdigit() and not direct_raw:
            return fallback_gid, ch_id, ch_id
        tab.toast("Channel unavailable", "Nighty cannot access that voice channel.", "ERROR")
        return None, None, None

    def nk_select_server(guild_id):
        nonlocal selected_server_id, selected_channel_id
        gid = str(guild_id or "").strip()
        selected_server_id = gid if gid.isdigit() else None
        selected_channel_id = None
        push_dashboard_state(immediate=True)

    def nk_select_channel(channel_id):
        nonlocal selected_channel_id
        cid = str(channel_id or "").strip()
        selected_channel_id = cid if cid.isdigit() else None

    async def nk_join_voice(payload):
        gid, cid, cname = await resolve_join_channel(payload)
        if not gid or not cid:
            return
        if not await connect(gid, cid):
            tab.toast("Join failed", "Nighty could not send the voice join request.", "ERROR")
            return
        for _ in range(10):
            await asyncio.sleep(0.4)
            if await sync_voice_state(update_ui=True):
                tab.toast("Connected", f"Joined #{cname}.", "SUCCESS")
                return
        set_managed_target()
        push_dashboard_state()
        tab.toast("Timed out", f"Discord did not confirm #{cname}.", "ERROR")

    async def nk_load_full(payload):
        nonlocal is_muted, is_deafened, is_streaming, is_camera_on
        gid, cid, cname = await resolve_join_channel(payload)
        if not gid or not cid:
            return
        old = (is_muted, is_deafened, is_streaming, is_camera_on)
        is_muted = is_deafened = is_streaming = is_camera_on = True
        if not await connect(gid, cid):
            is_muted, is_deafened, is_streaming, is_camera_on = old
            push_dashboard_state()
            tab.toast("Join failed", "Could not send full-load voice join.", "ERROR")
            return
        for _ in range(12):
            await asyncio.sleep(0.4)
            if get_current_voice_channel():
                schedule_primary_stream_start(gid, cid)
                d = load_data()
                d["settings"].update({"muted": True, "deafened": True, "streaming": True, "camera_on": True})
                save_data(d)
                if is_mirror_controls:
                    await sync_managed_voice_controls(mute=True, deaf=True, stream=True, video=True)
                await sync_voice_state(update_ui=True)
                tab.toast("Loaded Full", f"Joined #{cname} with Mute, Deafen, Stream, and Camera.", "SUCCESS")
                return
        is_muted, is_deafened, is_streaming, is_camera_on = old
        set_managed_target()
        push_dashboard_state()
        tab.toast("Timed out", f"Discord did not confirm #{cname}.", "ERROR")

    async def nk_leave_voice():
        if await disconnect_from_voice(intentional=True):
            tab.toast("Disconnected", "Left the voice channel.", "SUCCESS")
        else:
            tab.toast("Not connected", "No active managed voice session.", "INFO")
        push_dashboard_state()

    async def nk_refresh_servers():
        push_dashboard_state()
        tab.toast("Refreshed", "Reloaded servers, channels, and participants.", "SUCCESS")

    async def nk_set_channel_status(text):
        cur = get_current_voice_channel()
        if not cur:
            tab.toast("Not connected", "Connect through VC Manager first.", "ERROR")
            return
        ok, res = await set_voice_channel_status(cur, str(text or ""))
        if ok:
            runtime_state.setdefault("channel_status_cache", {})[str(cur.id)] = res
            tab.toast("Channel Status", "Updated" if res else "Cleared", "SUCCESS")
            push_dashboard_state(immediate=True, force=True)
        else:
            tab.toast("Channel Status", res, "ERROR")
            push_dashboard_state(immediate=True)

    async def nk_set_control(payload):
        nonlocal is_mirror_controls
        payload = payload if isinstance(payload, dict) else {}
        key = str(payload.get("key") or "")
        if key == "mirror":
            is_mirror_controls = not is_mirror_controls
            if not update_data(lambda d: d["settings"].__setitem__("mirror_controls_to_alts", is_mirror_controls)):
                is_mirror_controls = not is_mirror_controls
                push_dashboard_state(immediate=True, force=True)
                tab.toast("Save failed", "Could not save Mirror to Alts setting.", "ERROR")
                return
            push_dashboard_state(immediate=True)
            tab.toast("Mirror to Alts", "Enabled" if is_mirror_controls else "Disabled", "SUCCESS")
            return
        if not is_actually_connected():
            push_dashboard_state(immediate=True, force=True)
            tab.toast("Not connected", "Join a voice channel before toggling controls.", "ERROR")
            return
        cur_map = {"mute": is_muted, "deaf": is_deafened, "stream": is_streaming, "video": is_camera_on}
        if key not in cur_map:
            return
        target_val = not cur_map[key]
        if await update_voice_state(**{key: target_val}):
            lbl = {"mute": "Microphone mute", "deaf": "Audio deafen", "stream": "Screen share", "video": "Camera"}[key]
            tab.toast(lbl, "Enabled" if target_val else "Disabled", "SUCCESS")
        else:
            push_dashboard_state(immediate=True, force=True)
            tab.toast("Control failed", "Discord rejected the voice control update.", "ERROR")

    async def nk_set_auto(key):
        nonlocal is_auto_reconnect, is_alt_auto_reconnect, is_lock_channel, is_leave_when_alone, is_activity_alerts, is_auto_follow, is_auto_view_stream
        key = str(key or "")
        if key in ("ephemeral", "use_theme", "detailed_status"):
            s = get_slash_response_settings()
            s[key] = not bool(s.get(key, True))
            if not save_slash_response_settings(s):
                push_dashboard_state(immediate=True, force=True)
                tab.toast("Save failed", "Could not save slash setting.", "ERROR")
                return
            push_dashboard_state()
            tab.toast("Slash Settings", f"{key.replace('_', ' ').title()}: {'On' if s[key] else 'Off'}", "SUCCESS")
            return

        if key == "auto_reconnect":
            is_auto_reconnect = not is_auto_reconnect
            update_data(lambda d: d["settings"].__setitem__("auto_reconnect", is_auto_reconnect))
            if not is_auto_reconnect:
                rt = runtime_state.get("startup_voice_restore")
                if rt and not rt.done():
                    rt.cancel()
        elif key == "alt_auto_reconnect":
            is_alt_auto_reconnect = not is_alt_auto_reconnect
            update_data(lambda d: d["settings"].__setitem__("alt_auto_reconnect", is_alt_auto_reconnect))
            for cl in list(token_clients.values()):
                if cl._effective_auto_reconnect() and not cl._terminal_failure and not cl._closing:
                    if not cl._gateway_transport_alive():
                        cl._schedule_reconnect(0)
                    elif cl.desired_channel_id and not cl.is_in_vc:
                        cl._schedule_voice_restore(0)
                elif not cl._effective_auto_reconnect():
                    if cl.reconnect_task and not cl.reconnect_task.done():
                        cl.reconnect_task.cancel()
                    if cl._restore_task and not cl._restore_task.done():
                        cl._restore_task.cancel()
        elif key == "lock_channel":
            is_lock_channel = not is_lock_channel
            update_data(lambda d: d["settings"].__setitem__("lock_channel", is_lock_channel))
        elif key == "leave_when_alone":
            is_leave_when_alone = not is_leave_when_alone
            update_data(lambda d: d["settings"].__setitem__("leave_when_alone", is_leave_when_alone))
        elif key == "activity_alerts":
            is_activity_alerts = not is_activity_alerts
            update_data(lambda d: d["settings"].__setitem__("activity_alerts", is_activity_alerts))
        elif key == "auto_follow":
            if not is_auto_follow and not str(follow_target_id or "").isdigit():
                push_dashboard_state(immediate=True, force=True)
                tab.toast("Target required", "Save a numeric Discord User ID before enabling Auto-Follow.", "ERROR")
                return
            is_auto_follow = not is_auto_follow
            update_data(lambda d: d["settings"].__setitem__("auto_follow", is_auto_follow))
        elif key == "auto_view_stream":
            is_auto_view_stream = not is_auto_view_stream
            update_data(lambda d: d["settings"].__setitem__("auto_view_stream", is_auto_view_stream))
            if is_auto_view_stream:
                for cl in list(token_clients.values()):
                    if cl.is_in_vc:
                        cl._maybe_auto_view_stream()
        push_dashboard_state()

    async def nk_set_auto_view_target(raw_id):
        nonlocal auto_view_target_id
        cleaned = re.sub(r"[^0-9]+", "", str(raw_id or ""))
        if cleaned and not is_valid_snowflake(cleaned):
            tab.toast("Invalid User ID", "Enter a valid Discord User ID or leave blank for any streamer.", "ERROR")
            return
        auto_view_target_id = cleaned
        update_data(lambda d: d["settings"].__setitem__("auto_view_target_id", auto_view_target_id))
        if is_auto_view_stream:
            for cl in list(token_clients.values()):
                if cl.is_in_vc:
                    cl._maybe_auto_view_stream()
        push_dashboard_state()
        tab.toast("Auto-View Target", f"Target set to {cleaned}" if cleaned else "Set to any active streamer.", "SUCCESS")

    async def nk_save_pacing(payload):
        nonlocal pacing_join_min, pacing_join_max, pacing_anti_move, pacing_reconnect_base
        payload = payload if isinstance(payload, dict) else {}
        def _clamp(val, lo, hi, default):
            try:
                f = float(val)
                if not math.isfinite(f):
                    return default
                return round(min(max(f, lo), hi), 2)
            except (TypeError, ValueError):
                return default
        jmin = _clamp(payload.get("join_min"), 0.2, 15.0, pacing_join_min)
        jmax = _clamp(payload.get("join_max"), 0.5, 30.0, pacing_join_max)
        if jmax < jmin:
            jmax = jmin
        am = _clamp(payload.get("anti_move"), 0.6, 30.0, pacing_anti_move)
        rb = _clamp(payload.get("reconnect_base"), 1.0, 60.0, pacing_reconnect_base)
        pacing_join_min, pacing_join_max, pacing_anti_move, pacing_reconnect_base = jmin, jmax, am, rb
        update_data(lambda d: d["settings"].update({
            "pacing_join_min": jmin,
            "pacing_join_max": jmax,
            "pacing_anti_move": am,
            "pacing_reconnect_base": rb,
        }))
        push_dashboard_state()
        tab.toast("Pacing Saved", f"Stagger {jmin}s–{jmax}s · Anti-Move {am}s · Reconnect {rb}s.", "SUCCESS")

    async def nk_soundboard_refresh():
        nonlocal soundboard_cache, soundboard_guild_id
        cur = get_current_voice_channel()
        if not cur or not getattr(cur, "guild", None):
            tab.toast("Not connected", "Join a server voice channel first.", "ERROR")
            return
        gid = str(cur.guild.id)
        ok, items, err = await fetch_guild_soundboard_sounds(gid)
        if ok:
            soundboard_cache = items
            soundboard_guild_id = gid
            push_dashboard_state(immediate=True, force=True)
            tab.toast("Soundboard", f"Loaded {len(items)} sound(s).", "SUCCESS")
        else:
            tab.toast("Soundboard Error", err or "Could not load soundboard sounds.", "ERROR")

    async def nk_soundboard_play(sound_id):
        cur = get_current_voice_channel()
        if not cur:
            tab.toast("Not connected", "Join a voice channel first.", "ERROR")
            return
        sid = str(sound_id or "").strip()
        item = next((i for i in soundboard_cache if i["id"] == sid), None)
        ok, err = await play_soundboard_sound(cur, sid, item.get("guild_id") if item else None)
        if ok:
            tab.toast("Soundboard", f"Played {item['name'] if item else sid}.", "SUCCESS")
        else:
            tab.toast("Soundboard Error", err or "Could not play sound.", "ERROR")

    async def nk_set_follow_target(raw_id):
        nonlocal follow_target_id, is_auto_follow
        cleaned = re.sub(r"\D", "", str(raw_id or ""))
        if cleaned and not (17 <= len(cleaned) <= 20):
            tab.toast("Invalid User ID", "Enter a 17-20 digit Discord User ID.", "ERROR")
            return
        follow_target_id = cleaned
        if not cleaned:
            is_auto_follow = False
        update_data(lambda d: d["settings"].update({"follow_target_id": follow_target_id, "auto_follow": is_auto_follow}))
        push_dashboard_state()
        tab.toast("Follow target", f"Target set to {cleaned}" if cleaned else "Cleared follow target.", "SUCCESS")

    async def nk_quick_follow(uid):
        nonlocal follow_target_id, is_auto_follow
        cleaned = re.sub(r"\D", "", str(uid or ""))
        if not cleaned or not (17 <= len(cleaned) <= 20):
            return
        follow_target_id = cleaned
        is_auto_follow = True
        update_data(lambda d: d["settings"].update({"follow_target_id": cleaned, "auto_follow": True}))
        push_dashboard_state()
        tab.toast("Auto-Follow enabled", f"Now following user {cleaned}.", "SUCCESS")

    async def nk_save_timer(mins_val):
        nonlocal pending_timer_minutes
        pending_timer_minutes = timer_minutes(mins_val)
        update_data(lambda d: d["settings"].__setitem__("auto_disconnect_minutes", pending_timer_minutes if pending_timer_minutes > 0 else None))
        await schedule_disconnect(pending_timer_minutes)
        push_dashboard_state()
        tab.toast("Disconnect timer", f"Set to {pending_timer_minutes} min" if pending_timer_minutes > 0 else "Disabled", "SUCCESS")

    def nk_preset_save(name_val):
        cur = get_current_voice_channel()
        if not cur:
            tab.toast("Not connected", "Connect through VC Manager before saving a preset.", "ERROR")
            return False
        pname = str(name_val or "").strip()[:32]
        if not pname:
            tab.toast("Name required", "Enter a preset name.", "ERROR")
            return False
        entry_payload = {
            "guild_id": str(cur.guild.id),
            "guild_name": str(cur.guild.name),
            "channel_id": str(cur.id),
            "channel_name": str(cur.name),
            "muted": bool(is_muted),
            "deafened": bool(is_deafened),
            "streaming": bool(is_streaming),
            "camera_on": bool(is_camera_on),
        }
        over_limit = [False]

        def _apply(d):
            presets = d.setdefault("presets", {})
            if pname not in presets and len(presets) >= 100:
                over_limit[0] = True
                return False
            presets[pname] = entry_payload

        if not update_data(_apply):
            if over_limit[0]:
                tab.toast("Preset limit", "Maximum 100 presets reached.", "ERROR")
            return False
        push_dashboard_state()
        tab.toast("Preset saved", f"Saved {pname} (#{cur.name}).", "SUCCESS")
        return True

    async def nk_preset_load(name_val):
        nonlocal is_muted, is_deafened, is_streaming, is_camera_on
        pname = str(name_val or "").strip()
        entry = load_data().get("presets", {}).get(pname)
        if not entry or not str(entry.get("guild_id") or "").isdigit() or not str(entry.get("channel_id") or "").isdigit():
            return
        old_state = (is_muted, is_deafened, is_streaming, is_camera_on)
        is_muted = bool(entry.get("muted", False))
        is_deafened = bool(entry.get("deafened", False))
        is_streaming = bool(entry.get("streaming", False))
        is_camera_on = bool(entry.get("camera_on", False))
        if not await connect(entry["guild_id"], entry["channel_id"]):
            is_muted, is_deafened, is_streaming, is_camera_on = old_state
            tab.toast("Preset failed", f"Could not join #{entry.get('channel_name', 'channel')}.", "ERROR")
            return
        update_data(lambda d: d["settings"].update({"muted": is_muted, "deafened": is_deafened, "streaming": is_streaming, "camera_on": is_camera_on}))
        if is_streaming:
            schedule_primary_stream_start(entry["guild_id"], entry["channel_id"])
        await sync_voice_state(update_ui=True)
        if is_mirror_controls:
            await sync_managed_voice_controls(
                mute=is_muted,
                deaf=is_deafened,
                stream=is_streaming,
                video=is_camera_on,
            )
        tab.toast("Preset loaded", f"Loaded {pname}.", "SUCCESS")

    def nk_preset_delete(name_val):
        pname = str(name_val or "").strip()
        removed = [False]

        def _apply(d):
            if pname in d.get("presets", {}):
                d["presets"].pop(pname, None)
                removed[0] = True
                return True
            return False

        if update_data(_apply) and removed[0]:
            push_dashboard_state()
            tab.toast("Preset deleted", f"Removed {pname}.", "SUCCESS")

    def nk_watch_add(raw_uid):
        uid = re.sub(r"\D", "", str(raw_uid or ""))
        if not uid or not (17 <= len(uid) <= 20):
            tab.toast("User ID required", "Enter a 17-20 digit Discord User ID.", "ERROR")
            return False
        if uid not in watchlist_ids and len(watchlist_ids) >= 100:
            tab.toast("Watchlist limit", "Maximum 100 watched users reached.", "ERROR")
            return False
        watchlist_ids.add(uid)
        update_data(lambda d: d.__setitem__("watchlist", sorted(watchlist_ids)))
        push_dashboard_state()
        tab.toast("Watchlist", f"Watching user {uid}.", "SUCCESS")
        return True

    def nk_watch_remove(raw_uid):
        uid = re.sub(r"\D", "", str(raw_uid or ""))
        if uid in watchlist_ids:
            watchlist_ids.discard(uid)
            update_data(lambda d: d.__setitem__("watchlist", sorted(watchlist_ids)))
            push_dashboard_state()
            tab.toast("Watchlist", f"Removed {uid}.", "INFO")

    async def nk_watch_join():
        if not last_watchlist_sighting:
            return
        t = dict(last_watchlist_sighting)
        if await connect(t["guild_id"], t["channel_id"]):
            await sync_voice_state(update_ui=True)
            tab.toast("Joining sighted user", f"Joining {t['name']} in #{t['channel_name']}.", "SUCCESS")

    async def nk_snipe_toggle(payload):
        nonlocal sniper_target
        if sniper_target:
            old = sniper_target["channel_name"]
            sniper_target = None
            push_dashboard_state()
            tab.toast("Sniper disarmed", f"Stopped sniping #{old}.", "INFO")
            return
        payload = payload if isinstance(payload, dict) else {}
        cid = extract_channel_id(payload.get("direct")) or str(payload.get("channel_id") or selected_channel_id or "").strip()
        if not cid.isdigit():
            tab.toast("Select a channel", "Choose a voice channel or paste its ID first.", "ERROR")
            return
        ch = bot.get_channel(int(cid))
        if not is_voice_channel(ch):
            tab.toast("Invalid channel", "Select an accessible voice channel.", "ERROR")
            return
        limit = int(getattr(ch, "user_limit", 0) or 0)
        cnt = len(get_channel_participant_entries(ch)[0])
        if limit == 0 or cnt < limit:
            if await connect(ch.guild.id, ch.id):
                await sync_voice_state(update_ui=True)
                tab.toast("Slot open", f"Joined #{ch.name} right away.", "SUCCESS")
            return
        sniper_target = {"guild_id": str(ch.guild.id), "channel_id": str(ch.id), "channel_name": str(ch.name)}
        push_dashboard_state()
        tab.toast("Sniper armed", f"Waiting for an open slot in #{ch.name} ({cnt}/{limit}).", "SUCCESS")

    _token_import_busy = [False]

    async def nk_add_token(payload):
        def reply_form(msg, err=True, clear=False):
            nk_send("vc_tok_add", {"type": "tok_form", "message": msg, "error": err, "clear": clear})

        if _token_import_busy[0]:
            reply_form("Another token operation is already in progress. Wait a moment.")
            return
        _token_import_busy[0] = True
        try:
            payload = payload if isinstance(payload, dict) else {}
            tok = clean_token_input(payload.get("token"))
            label_in = str(payload.get("name") or "").strip()[:64]
            plat = str(payload.get("platform") or "web").strip().lower()
            if plat not in ("desktop", "web", "mobile", "vr"):
                plat = "web"

            if not tok:
                reply_form("Paste a Discord user token first.")
                return
            if len(tok) > 256 or tok.lower().startswith(("bot ", "bearer ")) or any(c.isspace() or ord(c) < 32 or ord(c) > 126 for c in tok):
                reply_form("Invalid token format. Paste the raw user token.")
                return
            data = load_tokens()
            if data.get("_load_error"):
                reply_form(data["_load_error"])
                return
            if len(data.get("tokens", [])) >= 100:
                reply_form("Managed Accounts limit (100) reached. Remove an unused account first.")
                return
            if any(isinstance(i, dict) and str(i.get("token", "")).strip() == tok for i in data.get("tokens", [])):
                reply_form("Managed Accounts already contains this token.")
                return

            vendor_id = str(uuid.uuid4())
            launch_id = str(uuid.uuid4())
            ok, uinfo, verr = await verify_discord_token(
                tok,
                platform=plat,
                device_vendor_id=vendor_id,
                client_launch_id=launch_id,
            )
            if not ok:
                reply_form(verr)
                tab.toast("Token rejected", verr, "ERROR")
                return

            uid = str(uinfo.get("id") or "")
            prim_id = str(getattr(getattr(bot, "user", None), "id", "") or "")
            if uid and prim_id and uid == prim_id:
                reply_form("That token belongs to your active Nighty primary account.")
                return
            if uid and any(getattr(c, "user_id", None) == uid for c in token_clients.values()):
                reply_form("That Discord account is already in Managed Accounts.")
                return

            dname = str(uinfo.get("global_name") or uinfo.get("username") or "").strip()
            name = (label_in or dname or f"Account #{len(token_clients) + 1}")[:64]
            new_id = str(uuid.uuid4())
            with file_lock:
                fresh = load_tokens()
                if fresh.get("_load_error"):
                    reply_form(fresh["_load_error"])
                    return
                if any(isinstance(i, dict) and str(i.get("token", "")).strip() == tok for i in fresh.get("tokens", [])):
                    reply_form("Managed Accounts already contains this token.")
                    return
                fresh["tokens"].append({
                    "id": new_id,
                    "token": tok,
                    "name": name,
                    "user_id": uid,
                    "platform": plat,
                    "presence_status": "online",
                    "device_vendor_id": vendor_id,
                    "client_launch_id": launch_id,
                    "preferred_guild_id": "",
                    "preferred_channel_id": "",
                    "stay_connected": False,
                })
                if not save_tokens(fresh):
                    reply_form("Could not write vc_manager_tokens.json. Check permissions.")
                    return

            client = GatewayVoiceClient(
                tok,
                name=name,
                record_id=new_id,
                platform=plat,
                presence_status="online",
                device_vendor_id=vendor_id,
                client_launch_id=launch_id,
            )
            client.user_id = uid or None
            av_hash = str(uinfo.get("avatar") or "")
            if uid and av_hash:
                ext = "gif" if av_hash.startswith("a_") else "png"
                client.avatar_url = f"https://cdn.discordapp.com/avatars/{uid}/{av_hash}.{ext}?size=64"
            elif uid:
                client.avatar_url = f"https://cdn.discordapp.com/embed/avatars/{(int(uid) >> 22) % 6}.png"
            token_clients[new_id] = client
            safe_create_task(client.start_gateway())
            push_dashboard_state()
            reply_form(f"Added {name} ({plat}). Connecting gateway...", err=False, clear=True)
            tab.toast("Account added", f"{name} verified and starting gateway.", "SUCCESS")
        except Exception as err:
            print(f"[VC Manager] Add token error: {sanitize_log_text(err)}", type_="ERROR")
            reply_form("Unexpected error while adding this token. Check the Nighty console.")
        finally:
            _token_import_busy[0] = False

    async def nk_bulk_import(raw_text):
        def reply_bulk(msg, err=True, clear=False):
            nk_send("vc_tok_add", {"type": "bulk_form", "message": msg, "error": err, "clear": clear})

        if _token_import_busy[0]:
            reply_bulk("Another token operation is already in progress. Wait a moment.")
            return
        _token_import_busy[0] = True
        try:
            lines = [ln.strip() for ln in str(raw_text or "").splitlines() if ln.strip()]
            if not lines:
                reply_bulk("Paste at least one token.")
                return
            if len(lines) > 50:
                reply_bulk("Bulk import supports up to 50 tokens per batch.")
                return
            data = load_tokens()
            if data.get("_load_error"):
                reply_bulk(data["_load_error"])
                return
            remaining_slots = max(0, 100 - len(data.get("tokens", [])))
            if remaining_slots <= 0:
                reply_bulk("Managed Accounts limit (100) reached.")
                return
            existing_toks = {str(i.get("token", "")).strip() for i in data.get("tokens", []) if isinstance(i, dict)}
            existing_uids = {str(getattr(c, "user_id", "") or "") for c in token_clients.values() if getattr(c, "user_id", None)}
            prim_id = str(getattr(getattr(bot, "user", None), "id", "") or "")
            added = 0
            skipped = 0
            staged_records = []

            for idx, line in enumerate(lines):
                if len(staged_records) >= remaining_slots:
                    skipped += len(lines) - idx
                    break
                label = ""
                cand = line
                if ":" in line and not line.lower().startswith("authorization:"):
                    lpart, rpart = line.split(":", 1)
                    if "." in rpart and len(rpart.strip()) >= 20:
                        label, cand = lpart.strip()[:64], rpart
                tok = clean_token_input(cand)
                if not tok or len(tok) > 256 or tok in existing_toks or tok.lower().startswith(("bot ", "bearer ")) or any(c.isspace() or ord(c) < 32 or ord(c) > 126 for c in tok):
                    skipped += 1
                    continue
                if idx > 0:
                    await asyncio.sleep(1.0)
                vid = str(uuid.uuid4())
                lid = str(uuid.uuid4())
                ok, uinfo, err_msg = await verify_discord_token(tok, platform="web", device_vendor_id=vid, client_launch_id=lid)
                if not ok or not uinfo:
                    if "rate-limited" in str(err_msg or "").lower():
                        skipped += len(lines) - idx
                        break
                    skipped += 1
                    continue
                uid = str(uinfo.get("id") or "")
                if (uid and uid == prim_id) or (uid and uid in existing_uids):
                    skipped += 1
                    continue
                dname = str(uinfo.get("global_name") or uinfo.get("username") or "").strip()
                name = (label or dname or f"Account #{len(token_clients) + len(staged_records) + 1}")[:64]
                nid = str(uuid.uuid4())
                rec = {
                    "id": nid, "token": tok, "name": name, "user_id": uid,
                    "platform": "web", "presence_status": "online", "device_vendor_id": vid, "client_launch_id": lid,
                    "preferred_guild_id": "", "preferred_channel_id": "", "stay_connected": False,
                }
                existing_toks.add(tok)
                if uid:
                    existing_uids.add(uid)
                av = str(uinfo.get("avatar") or "")
                av_url = (
                    f"https://cdn.discordapp.com/avatars/{uid}/{av}.{'gif' if av.startswith('a_') else 'png'}?size=64"
                    if (uid and av)
                    else (f"https://cdn.discordapp.com/embed/avatars/{(int(uid) >> 22) % 6}.png" if uid else "")
                )
                staged_records.append((rec, av_url))

            if staged_records:
                new_clients = []
                with file_lock:
                    fresh = load_tokens()
                    if fresh.get("_load_error"):
                        reply_bulk(fresh["_load_error"])
                        return
                    live_toks = {str(i.get("token", "")).strip() for i in fresh.get("tokens", []) if isinstance(i, dict)}
                    accepted = []
                    for rec, av_url in staged_records:
                        if rec["token"] in live_toks:
                            skipped += 1
                            continue
                        fresh["tokens"].append(rec)
                        live_toks.add(rec["token"])
                        accepted.append((rec, av_url))
                    if accepted and not save_tokens(fresh):
                        reply_bulk("Failed to write token file.")
                        return
                for rec, av_url in accepted:
                    cl = GatewayVoiceClient(
                        rec["token"],
                        name=rec["name"],
                        record_id=rec["id"],
                        platform=rec.get("platform", "web"),
                        device_vendor_id=rec["device_vendor_id"],
                        client_launch_id=rec.get("client_launch_id"),
                    )
                    cl.user_id = rec["user_id"] or None
                    cl.avatar_url = av_url
                    token_clients[rec["id"]] = cl
                    new_clients.append(cl)
                    added += 1
                for cl in new_clients:
                    safe_create_task(cl.start_gateway())
                if new_clients:
                    push_dashboard_state()
            msg = f"Imported {added} account(s)" + (f", skipped {skipped}." if skipped else ".")
            reply_bulk(msg, err=(added == 0), clear=(added > 0))
            tab.toast("Bulk Import", msg, "SUCCESS" if added > 0 else "ERROR")
        except Exception as err:
            print(f"[VC Manager] Bulk import error: {sanitize_log_text(err)}", type_="ERROR")
            reply_bulk("Unexpected error during bulk import. Check the Nighty console.")
        finally:
            _token_import_busy[0] = False

    def nk_bulk_control(key):
        k = str(key or "")
        if k in bulk_voice_state:
            bulk_voice_state[k] = not bulk_voice_state[k]
            push_dashboard_state()

    async def nk_bulk_action(action):
        act = str(action or "")
        clients = list(token_clients.items())
        if not clients:
            tab.toast("No managed accounts", "Add an account first.", "ERROR")
            return
        now_m = time.monotonic()
        if runtime_state.get("bulk_action_busy") or (now_m - float(runtime_state.get("bulk_action_last_at", 0.0))) < 1.0:
            tab.toast("Busy", "A bulk action is already running. Wait a moment.", "INFO")
            return
        runtime_state["bulk_action_busy"] = True
        runtime_state["bulk_action_last_at"] = now_m
        try:
            if act == "join_all":
                async def _staggered_ui_join(delay_s, cl, gid, cid):
                    if delay_s > 0:
                        await asyncio.sleep(delay_s)
                    return await cl.join_vc(
                        gid, cid,
                        mute=bulk_voice_state["mute"],
                        deaf=bulk_voice_state["deaf"],
                        stream=bulk_voice_state["stream"],
                        video=bulk_voice_state["video"],
                    )
                jobs = []
                cum_delay = 0.0
                for tid, cl in clients:
                    gid, cid, _ = resolve_token_join_destination(tid)
                    if gid and cid:
                        jobs.append(_staggered_ui_join(cum_delay, cl, gid, cid))
                        cum_delay += random.uniform(pacing_join_min, max(pacing_join_min, pacing_join_max))
                res = await asyncio.gather(*jobs, return_exceptions=True) if jobs else []
                ok_c = sum(r is True for r in res)
                push_dashboard_state()
                tab.toast("Join All", f"Connected {ok_c} of {len(clients)} accounts.", "SUCCESS" if ok_c == len(clients) else "INFO")
            elif act == "apply_controls":
                conn = [cl for _, cl in clients if cl.is_in_vc]
                if not conn:
                    tab.toast("None connected", "Connect at least one account first.", "ERROR")
                    return
                res = await asyncio.gather(*(cl.set_voice_controls(**bulk_voice_state) for cl in conn), return_exceptions=True)
                push_dashboard_state()
                tab.toast("Bulk Controls", f"Updated {sum(r is True for r in res)} / {len(conn)} accounts.", "SUCCESS")
            elif act == "check_all":
                healthy, flagged = 0, 0
                rate_limited = False
                for idx, (_, cl) in enumerate(clients):
                    if idx > 0:
                        await asyncio.sleep(1.0)
                    ok, _, err = await verify_discord_token(
                        cl.token,
                        platform=cl.platform,
                        device_vendor_id=cl.device_vendor_id,
                        client_launch_id=cl.client_launch_id,
                    )
                    if ok:
                        healthy += 1
                        cl._terminal_failure = False
                    else:
                        if "rate-limited" in err.lower():
                            rate_limited = True
                            break
                        flagged += 1
                        if "rejected this token" in err.lower():
                            cl._terminal_failure = True
                            cl._set_status("Token rejected", err)
                        else:
                            cl._set_status("Check failed", err)
                push_dashboard_state()
                if rate_limited:
                    tab.toast("Health Check Paused", f"{healthy} healthy, {flagged} flagged (stopped on Discord 429).", "ERROR")
                else:
                    tab.toast("Health Check", f"{healthy} healthy, {flagged} flagged.", "SUCCESS" if flagged == 0 else "ERROR")
            elif act == "reconnect_all":
                res = await asyncio.gather(*(cl.force_reconnect() for _, cl in clients), return_exceptions=True)
                push_dashboard_state()
                tab.toast("Reconnect All", f"Reconnected {sum(r is True for r in res)} / {len(clients)} gateways.", "SUCCESS")
            elif act == "leave_all":
                conn = [cl for _, cl in clients if cl.is_in_vc or cl.desired_channel_id]
                if not conn:
                    tab.toast("Nothing to leave", "No managed accounts are in voice.", "INFO")
                    return
                res = await asyncio.gather(*(cl.leave_vc() for cl in conn), return_exceptions=True)
                push_dashboard_state()
                tab.toast("Leave All", f"Disconnected {sum(r is True for r in res)} / {len(conn)} accounts.", "SUCCESS")
        finally:
            runtime_state["bulk_action_busy"] = False

    async def nk_dest_select_account(acct_id):
        nonlocal selected_token_id, selected_token_guild_id, selected_token_channel_id, dest_servers_cache, dest_channels_cache, dest_hint_text
        tid = str(acct_id or "").strip()
        selected_token_id = tid or None
        selected_token_guild_id = None
        selected_token_channel_id = None
        dest_servers_cache = []
        dest_channels_cache = []
        if not selected_token_id:
            dest_hint_text = ""
            push_dashboard_state()
            return
        client = token_clients.get(selected_token_id)
        if not client:
            dest_hint_text = "Account gateway not loaded."
            push_dashboard_state()
            return
        saved = get_saved_token_item(selected_token_id) or {}
        pref_g = str(saved.get("preferred_guild_id") or "")
        pref_c = str(saved.get("preferred_channel_id") or "")

        def fmt_srv(g):
            ic = str(g.get("icon") or "")
            ico_u = f"https://cdn.discordapp.com/icons/{g['id']}/{ic}.{'gif' if ic.startswith('a_') else 'png'}?size=64" if ic else ""
            return {"id": g["id"], "title": g["name"], "icon_url": ico_u}

        # Instant 0ms path when Gateway READY / GUILD_CREATE cache is already warm
        if client.guild_cache:
            dest_servers_cache = [fmt_srv(g) for g in client.guild_cache]
            if pref_g and any(g["id"] == pref_g for g in dest_servers_cache):
                selected_token_guild_id = pref_g
                cached_chs = client.channel_cache.get(pref_g)
                if cached_chs is not None:
                    dest_channels_cache = list(cached_chs)
                    if pref_c and any(c["id"] == pref_c for c in dest_channels_cache):
                        selected_token_channel_id = pref_c
                    dest_hint_text = ""
                    push_dashboard_state(immediate=True)
                    return
            dest_hint_text = ""
            push_dashboard_state(immediate=True)
            if selected_token_guild_id:
                chs = await client.fetch_voice_channels(selected_token_guild_id, force=False)
                if selected_token_id != tid or selected_token_guild_id != pref_g:
                    return
                dest_channels_cache = chs
                if pref_c and any(c["id"] == pref_c for c in dest_channels_cache):
                    selected_token_channel_id = pref_c
                push_dashboard_state(immediate=True)
            return

        dest_hint_text = f"Loading servers for {client.name}..."
        push_dashboard_state(immediate=True)
        if not client._gateway_transport_alive() and not client._starting:
            safe_create_task(client.start_gateway())
        guilds = await client.fetch_guilds(force=False)
        if selected_token_id != tid:
            return
        dest_servers_cache = [fmt_srv(g) for g in guilds]
        if pref_g and any(g["id"] == pref_g for g in dest_servers_cache):
            selected_token_guild_id = pref_g
            chs = await client.fetch_voice_channels(pref_g, force=False)
            if selected_token_id != tid or selected_token_guild_id != pref_g:
                return
            dest_channels_cache = chs
            if pref_c and any(c["id"] == pref_c for c in dest_channels_cache):
                selected_token_channel_id = pref_c
        dest_hint_text = ""
        push_dashboard_state(immediate=True)

    async def nk_dest_select_server(guild_id):
        nonlocal selected_token_guild_id, selected_token_channel_id, dest_channels_cache, dest_hint_text
        gid = str(guild_id or "").strip()
        gid = gid if gid.isdigit() else ""
        selected_token_guild_id = gid or None
        selected_token_channel_id = None
        dest_channels_cache = []
        cur_tid = str(selected_token_id or "")
        client = token_clients.get(cur_tid)
        if client and selected_token_guild_id:
            update_saved_token(cur_tid, preferred_guild_id=selected_token_guild_id)
            cached_chs = client.channel_cache.get(selected_token_guild_id)
            if cached_chs is not None:
                dest_channels_cache = list(cached_chs)
                push_dashboard_state(immediate=True)
                return
            push_dashboard_state(immediate=True)
            chs = await client.fetch_voice_channels(selected_token_guild_id, force=False)
            if selected_token_id != cur_tid or selected_token_guild_id != gid:
                return
            dest_channels_cache = chs
        push_dashboard_state(immediate=True)

    def nk_dest_select_channel(channel_id):
        nonlocal selected_token_channel_id, dest_hint_text
        cid = str(channel_id or "").strip()
        cid = cid if cid.isdigit() else ""
        selected_token_channel_id = cid or None
        if selected_token_id and selected_token_guild_id and selected_token_channel_id:
            update_saved_token(selected_token_id, preferred_guild_id=selected_token_guild_id, preferred_channel_id=selected_token_channel_id)
            dest_hint_text = "Destination saved."
        push_dashboard_state()

    async def nk_dest_set_presence(val):
        client = token_clients.get(str(selected_token_id or ""))
        if client and await client.set_presence(val):
            tab.toast("Presence updated", f"{client.name} is now {val}.", "SUCCESS")
            push_dashboard_state()

    async def nk_dest_refresh():
        tid = selected_token_id
        gid = selected_token_guild_id
        if not tid:
            return
        client = token_clients.get(tid)
        if client:
            guilds = await client.fetch_guilds(force=True)
            if selected_token_id != tid:
                return
            dest_servers_cache[:] = [{"id": g["id"], "title": g["name"], "icon_url": (f"https://cdn.discordapp.com/icons/{g['id']}/{g['icon']}.{'gif' if str(g['icon']).startswith('a_') else 'png'}?size=64" if g.get("icon") else "")} for g in guilds]
            if gid and selected_token_guild_id == gid:
                chs = await client.fetch_voice_channels(gid, force=True)
                if selected_token_id != tid or selected_token_guild_id != gid:
                    return
                dest_channels_cache[:] = chs
            push_dashboard_state()
            tab.toast("Refreshed", f"Reloaded servers for {client.name}.", "SUCCESS")

    async def nk_dest_join():
        client = token_clients.get(str(selected_token_id or ""))
        if not client or not selected_token_guild_id or not selected_token_channel_id:
            return
        ok = await client.join_vc(selected_token_guild_id, selected_token_channel_id, mute=is_muted, deaf=is_deafened, stream=is_streaming, video=is_camera_on)
        push_dashboard_state()
        if ok:
            tab.toast("Account connected", f"{client.name} joined voice.", "SUCCESS")
        else:
            tab.toast("Join pending / failed", client.last_error or "Discord has not confirmed the join yet.", "ERROR")

    async def nk_token_action(payload):
        nonlocal selected_token_id, selected_token_guild_id, selected_token_channel_id, dest_servers_cache, dest_channels_cache, dest_hint_text
        payload = payload if isinstance(payload, dict) else {}
        tid = str(payload.get("id") or "")
        act = str(payload.get("action") or "")
        client = token_clients.get(tid)
        if act == "copy_token":
            rec = get_saved_token_item(tid)
            tok_val = str(rec.get("token") or "") if rec else ""
            if tok_val and copy_text_to_system_clipboard(tok_val, auto_clear_seconds=25):
                tab.toast("Token copied", "Copied to clipboard (excluded from history, auto-clears in 25s).", "SUCCESS")
            else:
                tab.toast("Copy failed", "Could not access system clipboard.", "ERROR")
            return
        if act == "remove":
            with file_lock:
                data = load_tokens()
                if data.get("_load_error"):
                    tab.toast("Token file error", data["_load_error"], "ERROR")
                    return
                data["tokens"] = [i for i in data.get("tokens", []) if not isinstance(i, dict) or str(i.get("id") or "") != tid]
                saved = save_tokens(data)
            if saved:
                cl = token_clients.pop(tid, None)
                if cl:
                    await cl.close()
                if selected_token_id == tid:
                    selected_token_id = None
                    selected_token_guild_id = None
                    selected_token_channel_id = None
                    dest_servers_cache = []
                    dest_channels_cache = []
                    dest_hint_text = ""
                push_dashboard_state()
                tab.toast("Account removed", "Removed saved token.", "SUCCESS")
            return
        if not client:
            return
        if act == "join":
            gid, cid, _ = resolve_token_join_destination(tid)
            if not gid or not cid:
                tab.toast("Destination required", f"Pick a server and channel for {client.name} first.", "ERROR")
                return
            ok = await client.join_vc(gid, cid, mute=is_muted, deaf=is_deafened, stream=is_streaming, video=is_camera_on)
            push_dashboard_state()
            if ok:
                tab.toast("Account connected", f"{client.name} joined voice.", "SUCCESS")
        elif act == "leave":
            await client.leave_vc()
            push_dashboard_state()
            tab.toast("Disconnected", f"{client.name} left voice.", "SUCCESS")
        elif act in ("mute", "deaf", "stream", "video"):
            attr = {"mute": "is_muted", "deaf": "is_deafened", "stream": "desired_streaming", "video": "is_camera_on"}[act]
            await client.set_voice_controls(**{act: not bool(getattr(client, attr, False))})
            push_dashboard_state()
        elif act == "reconnect":
            tab.toast("Reconnecting", f"Resetting gateway for {client.name}...", "INFO")
            await client.force_reconnect()
            push_dashboard_state()
        elif act == "cycle_reconn":
            nxt = True if client.auto_reconnect_override is None else (False if client.auto_reconnect_override else None)
            client.auto_reconnect_override = nxt
            update_saved_token(tid, auto_reconnect_override=nxt)
            lbl = "Global" if nxt is None else ("Always On" if nxt else "Off")
            tab.toast("Auto-Reconnect Override", f"{client.name}: {lbl}", "SUCCESS")
            push_dashboard_state()
        elif act == "toggle_lock":
            client.lock_channel = not client.lock_channel
            update_saved_token(tid, lock_channel=client.lock_channel)
            tab.toast("Channel Lock", f"{client.name}: {'On' if client.lock_channel else 'Off'}", "SUCCESS")
            push_dashboard_state()
        elif act == "presence":
            val = str(payload.get("value") or "online")
            await client.set_presence(val)
            tab.toast("Presence", f"{client.name}: {val}", "SUCCESS")
            push_dashboard_state()
        elif act == "platform":
            tab.toast("Platform Locked", "Remove and re-add this account to change its platform. Switching live tokens causes Discord revocations.", "INFO")
        elif act == "watch_stream":
            sid = str(payload.get("streamer_id") or "").strip()
            sname = str(payload.get("streamer_name") or "").strip()
            if not is_valid_snowflake(sid):
                return
            ok = await client.watch_stream(sid, sname)
            push_dashboard_state()
            if ok:
                tab.toast("Viewing Stream", f"{client.name} is now viewing {sname or sid}.", "SUCCESS")
            else:
                tab.toast("View Failed", f"{client.name} could not join that stream.", "ERROR")
        elif act == "stop_watch":
            stopped = await client.stop_watching_stream(send_packet=True)
            push_dashboard_state()
            if stopped:
                tab.toast("Stopped Viewing", f"{client.name} left the stream.", "INFO")

    async def nk_alts_view_stream(user_id):
        sid = str(user_id or "").strip()
        if not is_valid_snowflake(sid):
            return
        now_m = time.monotonic()
        if runtime_state.get("alts_view_inflight") or (now_m - float(runtime_state.get("alts_view_last_at", 0.0))) < 0.8:
            return
        cur = get_current_voice_channel()
        if not cur:
            tab.toast("Not connected", "Join a voice channel first.", "ERROR")
            return
        cur_cid = str(cur.id)
        guild = getattr(cur, "guild", None)
        m_obj = guild.get_member(int(sid)) if guild else None
        sname = str(getattr(m_obj, "display_name", getattr(m_obj, "name", ""))) if m_obj else ""
        eligible = [
            c for c in token_clients.values()
            if c.is_in_vc and str(c.current_channel_id or "") == cur_cid and str(c.user_id or "") != sid
        ]
        if not eligible:
            tab.toast("No alts in channel", "Connect at least one managed account to this voice channel first.", "ERROR")
            return
        runtime_state["alts_view_inflight"] = True
        runtime_state["alts_view_last_at"] = now_m
        try:
            all_watching = all(str(c.watching_streamer_id or "") == sid for c in eligible)
            if all_watching:
                res = await asyncio.gather(*(c.stop_watching_stream(send_packet=True) for c in eligible), return_exceptions=True)
                ok_c = sum(r is True for r in res)
                push_dashboard_state()
                tab.toast("Stopped Viewing", f"Stopped {ok_c} / {len(eligible)} account(s) from viewing {sname or sid}.", "INFO")
            else:
                res = await asyncio.gather(*(c.watch_stream(sid, sname) for c in eligible), return_exceptions=True)
                ok_c = sum(r is True for r in res)
                push_dashboard_state()
                tab.toast("Viewing Stream", f"{ok_c} / {len(eligible)} account(s) now viewing {sname or sid}.", "SUCCESS" if ok_c else "ERROR")
        finally:
            runtime_state["alts_view_inflight"] = False

    def nk_get_state():
        st = build_dashboard_state()
        _ui_push_state["last_sig"] = json.dumps(st, separators=(",", ":"), sort_keys=False)
        return st

    DASH_HANDLERS = {
        "get_state": nk_get_state,
        "select_server": nk_select_server,
        "select_channel": nk_select_channel,
        "join_voice": nk_join_voice,
        "load_full": nk_load_full,
        "leave_voice": nk_leave_voice,
        "refresh_servers": nk_refresh_servers,
        "set_channel_status": nk_set_channel_status,
        "clear_channel_status": lambda: nk_set_channel_status(""),
        "set_control": nk_set_control,
        "set_auto": nk_set_auto,
        "set_follow_target": nk_set_follow_target,
        "set_auto_view_target": nk_set_auto_view_target,
        "save_pacing": nk_save_pacing,
        "soundboard_refresh": nk_soundboard_refresh,
        "soundboard_play": nk_soundboard_play,
        "quick_follow": nk_quick_follow,
        "alts_view_stream": nk_alts_view_stream,
        "save_timer": nk_save_timer,
        "preset_save": nk_preset_save,
        "preset_load": nk_preset_load,
        "preset_delete": nk_preset_delete,
        "watch_add": nk_watch_add,
        "watch_remove": nk_watch_remove,
        "watch_join": nk_watch_join,
        "snipe_toggle": nk_snipe_toggle,
        "open_profile": open_participant_profile,
        "open_logs": open_logs_popup,
        "open_analytics": open_analytics_popup,
        "open_channel_info": open_channel_info_popup,
        "add_token": nk_add_token,
        "bulk_import": nk_bulk_import,
        "bulk_control": nk_bulk_control,
        "bulk_action": nk_bulk_action,
        "dest_select_account": nk_dest_select_account,
        "dest_select_server": nk_dest_select_server,
        "dest_select_channel": nk_dest_select_channel,
        "dest_set_presence": nk_dest_set_presence,
        "dest_refresh": nk_dest_refresh,
        "dest_join": nk_dest_join,
        "token_action": nk_token_action,
    }

    def _pick(*keys):
        return {k: DASH_HANDLERS[k] for k in keys if k in DASH_HANDLERS}

    nk_view(conn_card, "vc_conn", html=CONN_HTML, css=CONN_CSS, js=CONN_JS, on=_pick("get_state", "select_server", "select_channel", "join_voice", "load_full", "leave_voice", "refresh_servers"), mode="shadow")
    nk_view(parts_card, "vc_parts", html=PARTS_HTML, css=PARTS_CSS, js=PARTS_JS, on=_pick("get_state", "open_profile", "quick_follow", "watch_add", "alts_view_stream"), mode="shadow")
    nk_view(vstatus_card, "vc_vstatus", html=VSTATUS_HTML, css=VSTATUS_CSS, js=VSTATUS_JS, on=_pick("get_state", "open_channel_info", "open_logs", "open_analytics"), mode="shadow")
    nk_view(cstatus_card, "vc_cstatus", html=CSTATUS_HTML, css=CSTATUS_CSS, js=CSTATUS_JS, on=_pick("get_state", "set_channel_status", "clear_channel_status"), mode="shadow")
    nk_view(controls_card, "vc_ctrls", html=CTRLS_HTML, css=CTRLS_CSS, js=CTRLS_JS, on=_pick("get_state", "set_control"), mode="shadow")
    nk_view(auto_card, "vc_auto", html=AUTO_HTML, css=AUTO_CSS, js=AUTO_JS, on=_pick("get_state", "set_auto", "set_follow_target", "set_auto_view_target", "save_pacing", "soundboard_refresh", "soundboard_play", "save_timer", "preset_save", "preset_load", "preset_delete", "watch_add", "watch_remove", "watch_join", "snipe_toggle"), mode="shadow")
    nk_view(tok_add_card, "vc_tok_add", html=TOK_ADD_HTML, css=TOK_ADD_CSS, js=TOK_ADD_JS, on=_pick("get_state", "add_token", "bulk_import", "bulk_control", "bulk_action", "set_control"), mode="shadow")
    nk_view(tok_dest_card, "vc_tok_dest", html=TOK_DEST_HTML, css=TOK_DEST_CSS, js=TOK_DEST_JS, on=_pick("get_state", "dest_select_account", "dest_select_server", "dest_select_channel", "dest_set_presence", "dest_refresh", "dest_join"), mode="shadow")
    nk_view(tok_tbl_card, "vc_tok_tbl", html=TOK_TBL_HTML, css=TOK_TBL_CSS, js=TOK_TBL_JS, on=_pick("get_state", "token_action", "open_logs"), mode="shadow")

    # ==================== STARTUP SEQUENCE ====================

    data = load_data()
    settings = data.get("settings", {})

    is_muted = as_bool(settings.get("muted", False))
    is_deafened = as_bool(settings.get("deafened", False))
    is_streaming = as_bool(settings.get("streaming", False))
    is_camera_on = as_bool(settings.get("camera_on", False))
    is_auto_reconnect = as_bool(settings.get("auto_reconnect", False))
    is_alt_auto_reconnect = as_bool(settings.get("alt_auto_reconnect", True))
    is_mirror_controls = as_bool(settings.get("mirror_controls_to_alts", True))
    is_lock_channel = as_bool(settings.get("lock_channel", False))
    is_activity_alerts = as_bool(settings.get("activity_alerts", False))
    is_leave_when_alone = as_bool(settings.get("leave_when_alone", False))
    is_auto_follow = as_bool(settings.get("auto_follow", False))
    follow_target_id = str(settings.get("follow_target_id", ""))
    if is_auto_follow and not follow_target_id.isdigit():
        is_auto_follow = False
    is_auto_view_stream = as_bool(settings.get("auto_view_stream", False))
    auto_view_target_id = str(settings.get("auto_view_target_id", "")).strip()
    if auto_view_target_id and not is_valid_snowflake(auto_view_target_id):
        auto_view_target_id = ""
    def _clamp_pacing(val, lo, hi, default):
        try:
            f = float(val)
            if not math.isfinite(f):
                return default
            return round(min(max(f, lo), hi), 2)
        except (TypeError, ValueError):
            return default

    pacing_join_min = _clamp_pacing(settings.get("pacing_join_min", 1.0), 0.2, 15.0, 1.0)
    pacing_join_max = _clamp_pacing(settings.get("pacing_join_max", 2.0), pacing_join_min, 30.0, max(2.0, pacing_join_min))
    pacing_anti_move = _clamp_pacing(settings.get("pacing_anti_move", 3.0), 0.6, 30.0, 3.0)
    pacing_reconnect_base = _clamp_pacing(settings.get("pacing_reconnect_base", 3.0), 1.0, 60.0, 3.0)

    bulk_voice_state.update({
        "mute": is_muted,
        "deaf": is_deafened,
        "stream": is_streaming,
        "video": is_camera_on,
    })
    watchlist_ids.update(
        str(uid).strip() for uid in data.get("watchlist", [])
        if str(uid).strip().isdigit()
    )

    saved_timer = timer_minutes(settings.get("auto_disconnect_minutes"))
    if saved_timer and is_actually_connected():
        safe_create_task(schedule_disconnect(saved_timer))

    init_token_clients()

    def version_tuple(value):
        parts = [int(part) for part in re.findall(r"\d+", str(value or ""))[:3]]
        return tuple((parts + [0, 0, 0])[:3])

    def _locate_current_script_file():
        try:
            scripts_root = Path(getScriptsPath()).resolve()
        except Exception:
            return None
        if not scripts_root.is_dir():
            return None
        cur_file = globals().get("__file__")
        if cur_file:
            try:
                p = Path(cur_file).resolve()
                if p.is_file() and p.suffix.lower() == ".py" and p.parent == scripts_root:
                    return p
            except Exception:
                pass
        fallback = None
        for cand in sorted(scripts_root.glob("*.py")):
            try:
                rp = cand.resolve()
                if rp.parent != scripts_root or not rp.is_file():
                    continue
                head = rp.read_text(encoding="utf-8", errors="ignore")
                if "def vc_manager_farm_script():" not in head or "aboveproof/Nighty-VC-Manager" not in head:
                    continue
                if f'SCRIPT_VERSION = "{SCRIPT_VERSION}"' in head or f"SCRIPT_VERSION = '{SCRIPT_VERSION}'" in head:
                    return rp
                if fallback is None:
                    fallback = rp
            except Exception:
                continue
        return fallback

    async def _apply_script_update(expected_version=""):
        if runtime_state.get("update_inflight"):
            return {"ok": False, "message": "An update is already running."}
        runtime_state["update_inflight"] = True
        try:
            target_path = _locate_current_script_file()
            if target_path is None:
                return {
                    "ok": False,
                    "message": "Could not locate your script file in Nighty's scripts folder. Download it from GitHub instead.",
                }
            timeout = aiohttp.ClientTimeout(total=30)
            headers = {"User-Agent": f"Nighty-VC-Manager/{SCRIPT_VERSION}"}
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
                async with session.get(VERSION_SOURCE_URL, allow_redirects=False) as response:
                    if response.status != 200:
                        return {"ok": False, "message": f"GitHub returned HTTP {response.status}. Try again later."}
                    new_bytes = await response.read()
            try:
                new_source = new_bytes.decode("utf-8")
            except UnicodeDecodeError:
                return {"ok": False, "message": "Downloaded file is not valid UTF-8. Update cancelled."}
            if (
                "@nightyScript(" not in new_source
                or "def vc_manager_farm_script():" not in new_source
                or "aboveproof/Nighty-VC-Manager" not in new_source
            ):
                return {"ok": False, "message": "Downloaded file did not match VC Manager markers. Update cancelled."}
            m_ver = re.search(r'^\s*SCRIPT_VERSION\s*=\s*["\']([^"\']+)["\']', new_source, re.MULTILINE)
            if not m_ver:
                return {"ok": False, "message": "Could not read version from downloaded script. Update cancelled."}
            dl_ver = m_ver.group(1).strip()
            if not re.fullmatch(r"\d+(?:\.\d+){0,3}(?:[-+][A-Za-z0-9.-]+)?", dl_ver):
                return {"ok": False, "message": "Downloaded script version format is invalid. Update cancelled."}
            if expected_version and dl_ver != str(expected_version).strip():
                return {"ok": False, "message": f"Expected v{expected_version} but GitHub served v{dl_ver}. Reload and try again."}
            if version_tuple(dl_ver) <= version_tuple(SCRIPT_VERSION):
                return {"ok": False, "message": f"You already have v{SCRIPT_VERSION} (remote is v{dl_ver})."}
            try:
                compile(new_source, "<vc_manager_update>", "exec")
            except SyntaxError as syn_err:
                return {"ok": False, "message": f"Downloaded script failed syntax check ({syn_err.msg}). Update cancelled."}

            # Save backup in scripts/json/ as .bak so Nighty will not double-load it.
            try:
                backup_dir = VC_DATA_PATH.parent
                backup_dir.mkdir(parents=True, exist_ok=True)
                safe_old = re.sub(r"[^A-Za-z0-9._-]+", "_", SCRIPT_VERSION)
                backup_path = backup_dir / f"VCManager_v{safe_old}.py.bak"
                shutil.copy2(target_path, backup_path)
            except Exception as bak_err:
                print(f"[VC Manager] Could not write pre-update backup: {sanitize_log_text(bak_err)}", type_="ERROR")

            tmp_path = target_path.with_name(f".{target_path.stem}.{uuid.uuid4().hex[:8]}.tmp")
            try:
                with open(tmp_path, "wb") as f:
                    f.write(new_bytes)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_path, target_path)
            except Exception as write_err:
                try:
                    if tmp_path.exists():
                        tmp_path.unlink()
                except Exception:
                    pass
                print(f"[VC Manager] Failed to write updated script: {sanitize_log_text(write_err)}", type_="ERROR")
                return {"ok": False, "message": "Could not overwrite the script file. Check folder permissions."}

            msg = f"Updated {target_path.name} to v{dl_ver}. Reload the script in Nighty (or restart Nighty) to apply."
            tab.toast("Update Installed", msg, "SUCCESS")
            return {"ok": True, "message": msg, "version": dl_ver}
        except asyncio.CancelledError:
            raise
        except Exception as err:
            print(f"[VC Manager] Auto-update failed: {sanitize_log_text(err)}", type_="ERROR")
            return {"ok": False, "message": "Download failed. Check your connection or open GitHub."}
        finally:
            runtime_state["update_inflight"] = False

    async def check_for_script_update():
        await asyncio.sleep(1.5)
        timeout = aiohttp.ClientTimeout(total=12)
        headers = {"User-Agent": f"Nighty-VC-Manager/{SCRIPT_VERSION}"}
        try:
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
                async with session.get(VERSION_SOURCE_URL, allow_redirects=False) as response:
                    if response.status != 200:
                        return
                    raw_head = await response.content.read(8192)
                    source = raw_head.decode("utf-8", errors="ignore")
            match = re.search(r'^\s*SCRIPT_VERSION\s*=\s*["\']([^"\']+)["\']', source, re.MULTILINE)
            if not match:
                match = re.search(r'name\s*=\s*["\']VC Manager v([^"\']+)["\']', source)
            if not match:
                return
            latest_version = match.group(1).strip()
            if not re.fullmatch(r"\d+(?:\.\d+){0,3}(?:[-+][A-Za-z0-9.-]+)?", latest_version):
                return
            if version_tuple(latest_version) <= version_tuple(SCRIPT_VERSION):
                return
            u_html = f"""
            <div class="p-card" style="width:min(440px,calc(100vw - 32px))">
              <div class="p-head"><h3 class="p-title">Update Available</h3><button type="button" class="p-btn" id="u-close">Dismiss</button></div>
              <div style="font-size:13px;color:#cbd5e1;line-height:1.5;">
                VC Manager <strong>v{nk_esc(latest_version)}</strong> is available on GitHub (you have v{nk_esc(SCRIPT_VERSION)}).
              </div>
              <div id="u-status" style="font-size:12px;color:#94a3b8;min-height:16px;" hidden></div>
              <div style="display:flex;justify-content:flex-end;gap:8px;flex-wrap:wrap;">
                <a href="{nk_esc(PROJECT_URL)}" target="_blank" rel="noopener noreferrer" class="p-btn" style="text-decoration:none;">Open GitHub</a>
                <button type="button" class="p-btn primary" id="u-install">Update Now</button>
              </div>
            </div>
            """
            u_js = """
            nk.$('#u-close').onclick = () => nk.close();
            nk.on(m => {
              if (!m || m.type !== 'update_result') return;
              const btn = nk.$('#u-install');
              const st = nk.$('#u-status');
              if (!btn || !st) return;
              st.hidden = false;
              if (m.ok) {
                st.style.color = '#4ade80';
                st.textContent = m.message || 'Update installed. Reload the script in Nighty.';
                btn.disabled = true;
                btn.textContent = 'Updated';
              } else {
                st.style.color = '#fca5a5';
                st.textContent = m.message || 'Update failed. Try Open GitHub instead.';
                btn.disabled = false;
                btn.textContent = 'Retry Update';
              }
            });
            nk.$('#u-install').onclick = function() {
              const btn = this;
              const st = nk.$('#u-status');
              if (btn.disabled) return;
              btn.disabled = true;
              btn.textContent = 'Updating...';
              st.hidden = false;
              st.style.color = '#94a3b8';
              st.textContent = 'Downloading update from GitHub...';
              nk.call('run_update');
            };
            """
            async def _run_update_for_popup():
                res = await _apply_script_update(latest_version)
                nk_send("vc_update_pop", {"type": "update_result", **res})
            nk_popup(
                "vc_update_pop",
                u_html,
                css=POPUP_BASE_CSS,
                js=u_js,
                on={"run_update": _run_update_for_popup},
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            return

    async def startup_sync():
        await asyncio.sleep(0.05)
        await sync_voice_state(update_ui=True)
        saved_channel = load_data().get("reconnect_channel") if is_auto_reconnect else None
        if saved_channel and not get_current_voice_channel():
            existing_restore = runtime_state.get("startup_voice_restore")
            if not existing_restore or existing_restore.done():
                async def restore_voice():
                    attempt = 0
                    while not runtime_state.get("closed"):
                        if not is_auto_reconnect or load_data().get("reconnect_channel") != saved_channel:
                            return
                        if get_current_voice_channel():
                            return
                        try:
                            guild = bot.get_guild(int(saved_channel["guild_id"]))
                            if guild and await connect(saved_channel["guild_id"], saved_channel["channel_id"]):
                                for _ in range(20):
                                    await asyncio.sleep(0.5)
                                    if get_current_voice_channel():
                                        await sync_voice_state(update_ui=True)
                                        return
                        except asyncio.CancelledError:
                            raise
                        except Exception as error:
                            print(f"[VC Manager] Startup voice restore failed: {sanitize_log_text(error)}", type_="ERROR")
                        attempt += 1
                        await asyncio.sleep(min(60, 3 * attempt))

                runtime_state["startup_voice_restore"] = safe_create_task(restore_voice())
        if token_clients:
            clients = list(token_clients.values())
            await asyncio.gather(*(c.start_gateway() for c in clients), return_exceptions=True)
            push_dashboard_state()

    async def background_health_ticker():
        while not runtime_state.get("closed"):
            try:
                await asyncio.sleep(5)
                if runtime_state.get("closed"):
                    break
                await sync_voice_state(update_ui=False)
                push_dashboard_state()
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"[VC Manager] Background sync error: {sanitize_log_text(e)}", type_="ERROR")

    def ensure_live_timer():
        existing = runtime_state.get("ticker_task")
        if existing and not existing.done():
            return existing
        runtime_state["ticker_task"] = safe_create_task(background_health_ticker())
        return runtime_state["ticker_task"]

    @bot.listen("on_ready")
    async def handle_bot_ready():
        if runtime_state.get("closed"):
            return
        await startup_sync()
        ensure_live_timer()

    runtime_state["listeners"].append(("on_ready", handle_bot_ready))

    tab.render()
    nk_boot()
    _flush_dashboard_state(force=True)

    bot_is_ready = getattr(bot, "is_ready", None)
    if not callable(bot_is_ready) or bot_is_ready():
        safe_create_task(startup_sync())
    runtime_state["update_check_task"] = safe_create_task(check_for_script_update())
    ensure_live_timer()

vc_manager_farm_script()
