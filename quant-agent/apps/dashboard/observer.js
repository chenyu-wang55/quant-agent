'use strict';
const $=id=>document.getElementById(id);
const money=n=>new Intl.NumberFormat('en-US',{style:'currency',currency:'USD',maximumFractionDigits:2}).format(n);
const pct=(n,sign=false)=>(sign&&n>0?'+':'')+(n*100).toFixed(2)+'%';
const colors=['#087f73','#62948c','#97b6a0','#b8c7a2','#b8a678','#8d929d','#b6c6cb','#cbbaab'];
const state={paper:null,study:null,analysis:null,observer:null,mode:'replay',key:'2026',head:null,range:'all',playing:null,chart:null};
const reasons={benchmark_below_ma200:'市场趋势未通过',trend_filter_failed:'个股趋势未通过',relative_strength_not_positive:'超额动量不为正',volatility_above_60pct:'波动率超限',portfolio_sector_or_gross_limit:'仓位上限'};
const sectors={Technology:'科技',Financials:'金融',ConsumerStaples:'必需消费',ConsumerDiscretionary:'可选消费',CommunicationServices:'通信',Energy:'能源',HealthCare:'医疗'};
function el(parent,tag,text,cls){const n=document.createElement(tag);if(text!==undefined)n.textContent=String(text);if(cls)n.className=cls;if(parent)parent.append(n);return n}
function tableRow(parent,values){const tr=el(parent,'tr');values.forEach(v=>{const td=el(tr,'td');if(v instanceof Node)td.append(v);else td.textContent=String(v)});return tr}
function emptyRow(parent,count,text){const tr=el(parent,'tr',undefined,'empty-row');const td=el(tr,'td',text);td.colSpan=count}
function tone(id,value,text){const n=$(id);n.textContent=text;n.classList.remove('positive','negative');if(Number.isFinite(value))n.classList.add(value>=0?'positive':'negative')}
async function read(url,optional=false){const r=await fetch(url,{cache:'no-store'});if(!r.ok){if(optional)return null;throw Error(url+' ('+r.status+')')}return r.json()}
function currentCase(){if(state.mode==='forward'){const a=state.paper?.forward;if(!a)return null;return {key:'forward',label:'前向模拟账户',start:a.started_at.slice(0,10),end:a.last_valued_date,initial_cash:a.config.initial_cash,equity_curve:a.equity_curve,orders:a.orders}}return state.paper?.replays?.cases.find(c=>c.key===state.key)||state.paper?.replays?.cases[0]||null}
function visiblePoints(){const c=currentCase();if(!c)return [];const p=c.equity_curve.slice(0,Math.min((state.head??c.equity_curve.length-1)+1,c.equity_curve.length));return state.range==='all'?p:p.slice(-Number(state.range))}
function stop(){if(state.playing)clearInterval(state.playing);state.playing=null;$('play').textContent='▶ 播放回放'}
function setMode(mode){stop();state.mode=mode;state.head=null;$('modeReplay').classList.toggle('selected',mode==='replay');$('modeForward').classList.toggle('selected',mode==='forward');$('scenario').disabled=mode==='forward';renderPortfolio()}
function renderPortfolio(){
 const c=currentCase();if(!c){$('periodSub').textContent='尚未生成模拟，请先运行研究初始化。';return}
 const all=c.equity_curve,n=all.length;state.head=Math.min(state.head??n-1,n-1);const head=all[state.head],initial=c.initial_cash||100000;
 $('periodTitle').textContent=c.label;$('periodSub').textContent=(c.start||'—')+' → '+(head?.date||'尚无结算日');
 $('playback').hidden=state.mode==='forward';$('playhead').max=String(Math.max(0,n-1));$('playhead').value=String(Math.max(0,state.head));$('playDate').textContent=head?.date||'—';$('playCount').textContent=n?(state.head+1)+' / '+n+' 交易日':'0 交易日';
 const equity=head?.equity??state.paper?.forward?.cash??initial;
 $('kpiEquity').textContent=money(equity);$('kpiCash').textContent='现金 '+money(head?.cash??equity);
 const ret=head?equity/initial-1:null,spy=head?head.benchmark_equity/initial-1:null;
 tone('kpiReturn',ret,ret===null?'—':pct(ret,true));$('kpiPnl').textContent=head?'净盈亏 '+money(equity-initial):'尚无可评估的前向收益';
 tone('kpiExcess',ret===null?null:ret-spy,ret===null?'—':pct(ret-spy,true));
 const dd=head?Math.min(0,...all.slice(0,state.head+1).map(p=>p.drawdown)):null;
 tone('kpiDrawdown',dd,dd===null?'—':pct(dd));$('kpiCost').textContent='累计模拟成本 '+money(head?.total_costs||0);
 $('chartNote').textContent=state.mode==='replay'?'历史逐日回放：决策只使用当时已发布的日线，随后开盘模拟成交。拖动时间轴，可查看当日持仓和成交。':'前向记录：计划必须先于未来开盘保存；完整日线发布后结算。缺失行情不补价，不回填从未记录的交易。';
 renderMonthly(all.slice(0,state.head+1),initial);renderEvaluation(c,all.slice(0,state.head+1));renderHoldings(head);renderOrders(c.orders,head?.date);drawCharts();
}
function renderMonthly(points,initial){$('monthly').replaceChildren();let previous=initial;const months={};for(const p of points){const m=p.date.slice(0,7);months[m]=(months[m]||1)*p.equity/previous;previous=p.equity}
 for(const [m,factor] of Object.entries(months)){const value=factor-1,cell=el($('monthly'),'div',undefined,'month-cell'+(value<0?' loss':''));el(cell,'small',m);el(cell,'strong',pct(value,true))}if(!points.length)el($('monthly'),'p','等待前向数据。','fineprint')}
function renderEvaluation(c,points){const area=$('evaluation');area.replaceChildren();if(!points.length){el(area,'p','前向账户尚无结算记录。先观察完整行情与真实时间中记录的虚拟成交。','evaluation-summary');return}
 const initial=c.initial_cash||100000,last=points.at(-1),ret=last.equity/initial-1,spy=last.benchmark_equity/initial-1;
 let peak=initial,spyDD=0;for(const p of points){peak=Math.max(peak,p.benchmark_equity);spyDD=Math.min(spyDD,p.benchmark_equity/peak-1)}
 const dd=Math.min(0,...points.map(p=>p.drawdown));
 for(const [label,text,good] of [['累计收益是否为正',ret>0?'是':'否',ret>0],['是否跑赢 SPY',ret>spy?'是':'否',ret>spy],['回撤是否低于 SPY',dd>spyDD?'是':'否',dd>spyDD]]){const row=el(area,'div',undefined,'evaluation-line');el(row,'span',label);el(row,'strong',text,good?'positive':'negative')}
 const summary=ret>spy?'这个区间的收益优于 SPY，仍需更多独立样本验证。':'这个区间未跑赢 SPY；目前没有显示出收益优势。';el(area,'p',summary,'evaluation-summary');
 if(c.double_cost_metrics)el(area,'p','双倍成本下完整区间收益 '+pct(c.double_cost_metrics.strategy.total_return,true)+'。','fineprint');
}
function renderHoldings(point){const holdings=point?.holdings||[],gross=point?.gross_exposure||0;$('holdDate').textContent=point?.date||'等待结算';$('grossValue').textContent=pct(gross).replace('.00','');$('allocationLegend').replaceChildren();$('holdings').replaceChildren();let angle=0;const stops=[];
 for(const [i,p] of holdings.entries()){const color=colors[i%colors.length],end=angle+p.weight*100;stops.push(color+' '+angle+'% '+end+'%');angle=end;const row=el($('allocationLegend'),'div',undefined,'allocation-legend');el(row,'i').style.background=color;el(row,'span',p.ticker);el(row,'strong',pct(p.weight));const tr=tableRow($('holdings'),[p.ticker,pct(p.weight),money(p.market_value),money(p.unrealized_pnl)]);tr.lastChild.className=p.unrealized_pnl>=0?'positive':'negative'}
 stops.push('#e8eee9 '+angle+'% 100%');$('allocationRing').style.background='conic-gradient('+stops.join(',')+')';const cashrow=el($('allocationLegend'),'div',undefined,'allocation-legend');el(cashrow,'i').style.background='#dce7dd';el(cashrow,'span','现金');el(cashrow,'strong',pct(1-gross));if(!holdings.length)emptyRow($('holdings'),4,point?'当日空仓；没有模拟股票持仓。':'尚未发生前向模拟成交。')}
function renderOrders(orders,date){$('orders').replaceChildren();const list=date?orders.filter(o=>o.date<=date):[];$('orderCount').textContent=list.length+' 条模拟成交';for(const o of list.slice(-60).reverse()){const side=el(null,'span',o.side==='BUY'?'买入':'卖出','side'+(o.side==='SELL'?' sell':'')),amount=el(null,'div',money(o.notional));el(amount,'small','成本 '+money(o.costs));const tr=tableRow($('orders'),[o.date,o.ticker,side,o.units.toFixed(3),amount]);tr.title='决策：'+o.decision_at+'；依据行情：'+o.data_date}if(!list.length)emptyRow($('orders'),5,'截至所选日期没有模拟成交。')}
function canvasSetup(id){const canvas=$(id),rect=canvas.getBoundingClientRect(),dpr=window.devicePixelRatio||1;canvas.width=Math.round(rect.width*dpr);canvas.height=Math.round(rect.height*dpr);const ctx=canvas.getContext('2d');ctx.scale(dpr,dpr);ctx.font='10px "Avenir Next",sans-serif';return {canvas,ctx,w:rect.width,h:rect.height}}
function drawCharts(hover=null){
 const points=visiblePoints();$('emptyChart').hidden=points.length>0;const main=canvasSetup('equityChart'),dd=canvasSetup('drawdownChart');state.chart={points,w:main.w};if(!points.length)return;
 const series=[[$('showStrategy').checked,'equity','#087f73'],[$('showSpy').checked,'benchmark_equity','#a6b5ba'],[$('show80').checked,'benchmark80_equity','#c2a56e']].filter(s=>s[0]);
 const margin={l:58,r:15,t:20,b:26},w=main.w-margin.l-margin.r,h=main.h-margin.t-margin.b;
 const values=points.flatMap(p=>series.map(s=>p[s[1]]));if(!values.length)return;
 let lo=Math.min(...values),hi=Math.max(...values),pad=(hi-lo)*.14||1000;lo-=pad;hi+=pad;
 const x=i=>margin.l+w*i/Math.max(1,points.length-1),y=v=>margin.t+h*(1-(v-lo)/(hi-lo)),ctx=main.ctx;
 ctx.textAlign='right';for(let i=0;i<=4;i++){const value=lo+(hi-lo)*i/4,yy=y(value);ctx.strokeStyle='#edf2ee';ctx.beginPath();ctx.moveTo(margin.l,yy);ctx.lineTo(main.w-margin.r,yy);ctx.stroke();ctx.fillStyle='#99aaa1';ctx.fillText('$'+(value/1000).toFixed(1)+'k',margin.l-9,yy+3)}
 ctx.textAlign='center';for(let i=0;i<=4;i++){const n=Math.round(i*(points.length-1)/4);ctx.fillStyle='#9cac9f';ctx.fillText(points[n].date.slice(2),x(n),main.h-5)}
 for(const [,field,color] of series){if(field==='equity'){const g=ctx.createLinearGradient(0,margin.t,0,margin.t+h);g.addColorStop(0,'#087f731a');g.addColorStop(1,'#087f7300');ctx.beginPath();points.forEach((p,i)=>i?ctx.lineTo(x(i),y(p[field])):ctx.moveTo(x(i),y(p[field])));ctx.lineTo(x(points.length-1),margin.t+h);ctx.lineTo(x(0),margin.t+h);ctx.closePath();ctx.fillStyle=g;ctx.fill()}
 ctx.beginPath();points.forEach((p,i)=>i?ctx.lineTo(x(i),y(p[field])):ctx.moveTo(x(i),y(p[field])));ctx.strokeStyle=color;ctx.lineWidth=field==='equity'?2:1.5;ctx.stroke()}
 if(hover!==null){const index=Math.max(0,Math.min(points.length-1,hover));ctx.beginPath();ctx.setLineDash([3,4]);ctx.strokeStyle='#a7bdb1';ctx.moveTo(x(index),margin.t);ctx.lineTo(x(index),margin.t+h);ctx.stroke();ctx.setLineDash([]);for(const [,field,color] of series){ctx.beginPath();ctx.arc(x(index),y(points[index][field]),3,0,Math.PI*2);ctx.fillStyle=color;ctx.fill()}}
 const d=dd.ctx,min=Math.min(-.01,...points.map(p=>p.drawdown)),dx=i=>margin.l+(dd.w-margin.l-margin.r)*i/Math.max(1,points.length-1),dy=v=>8+(dd.h-29)*v/min;
 for(let i=0;i<=2;i++){const v=min*i/2;d.strokeStyle='#f1f3ef';d.beginPath();d.moveTo(margin.l,dy(v));d.lineTo(dd.w-margin.r,dy(v));d.stroke();d.fillStyle='#a7afa6';d.textAlign='right';d.fillText(pct(v),margin.l-9,dy(v)+3)}
 d.beginPath();d.moveTo(dx(0),dy(0));points.forEach((p,i)=>d.lineTo(dx(i),dy(p.drawdown)));d.lineTo(dx(points.length-1),dy(0));d.closePath();d.fillStyle='#c56b5820';d.fill();d.beginPath();points.forEach((p,i)=>i?d.lineTo(dx(i),dy(p.drawdown)):d.moveTo(dx(i),dy(p.drawdown)));d.strokeStyle='#c78d7b';d.lineWidth=1.2;d.stroke();
}
$('equityChart').addEventListener('pointermove',e=>{const {points,w}=state.chart||{};if(!points?.length)return;const rect=e.currentTarget.getBoundingClientRect(),index=Math.max(0,Math.min(points.length-1,Math.round((e.clientX-rect.left-58)/(w-73)*(points.length-1)))),p=points[index];drawCharts(index);const tip=$('chartTooltip');tip.hidden=false;tip.textContent=p.date+'\n策略 '+money(p.equity)+'\nSPY  '+money(p.benchmark_equity)+'\n回撤 '+pct(p.drawdown);tip.style.left=Math.max(0,Math.min(w-180,e.clientX-rect.left+14))+'px';tip.style.top='18px'});
$('equityChart').addEventListener('pointerleave',()=>{$('chartTooltip').hidden=true;drawCharts()});
function renderForward(){const a=state.paper?.forward,refresh=state.paper?.refresh;if(!a){$('forwardStatus').textContent='尚未初始化前向虚拟账户。';return}$('forwardStart').textContent=new Date(a.started_at).toLocaleString('zh-CN',{hour12:false});$('forwardCash').textContent=money(a.cash);$('forwardFills').textContent=String(a.orders.length);$('forwardPending').textContent=a.pending_plan?a.pending_plan.session+' 开盘':'尚无';
 $('forwardBadge').textContent=refresh?.status==='updated'?'账户已更新':refresh?.status==='collecting'?'获取完整日线中':'等待完整数据';
 let text='尚无前向模拟成绩。';if(refresh?.status==='waiting_data')text='行情尚未通过完整性校验，账户暂停推进，不补价、不生成虚构成交。'+(refresh.required_data_date?'所需交易日：'+refresh.required_data_date+'。':'');else if(refresh?.status==='collecting')text='正在检查免费行情，已完成 '+(refresh.completed_symbols||0)+' / 21 个标的。';else if(refresh?.status==='updated')text='行情已更新至 '+refresh.data_date+'；按事先记录的计划结算虚拟账户。';
 $('forwardStatus').textContent=text;$('forwardStatus').title=refresh?.reason||'';const m=state.observer?.refresh_minutes;$('refreshSchedule').textContent=m?'观察服务运行期间，每 '+m+' 分钟检查一次完整日线；页面每60秒读取账户。'+(state.observer.next_check_at?'下次检查约 '+new Date(state.observer.next_check_at).toLocaleTimeString('zh-CN')+'。':''):'观察服务未启用周期数据刷新。';}
function renderStudy(){const source=state.study,r=source?.historical_report||source;if(r?.status!=='completed_research'){$('sourceNotice').textContent='真实研究暂不可用：'+(source?.status||'未生成');return}
 const date=r.selection.data_date,stale=source.status==='stale';$('sourceNotice').classList.toggle('good',!stale);$('sourceNotice').textContent=(stale?'数据有延迟 · 最新完整归档 '+date+'，应有行情 '+source.freshness.required_data_date+'。':'真实数据已归档至 '+date+'。')+' 下方历史回放可观察；前向账户只在完整日线到齐后推进。';
 $('selectionDate').textContent=date+(stale?' · 历史归档':'');$('selectionStatus').textContent=(r.selection.market_regime==='risk_off'?'SPY低于200日均线，风险门槛拒绝全部候选。':'市场趋势通过。')+'目标股票 '+r.selection.selected_count+' 只，现金 '+pct(r.selection.cash_weight)+'。规则分不代表胜率。';$('candidates').replaceChildren();
 for(const p of r.selection.candidates)tableRow($('candidates'),[p.ticker,sectors[p.sector]||p.sector,p.rule_score.toFixed(4),pct(p.relative_strength_63d,true),pct(p.target_weight),p.reasons.map(v=>reasons[v]||v).join(' / ')||'通过']);
 $('identity').textContent='研究编号 '+r.run_id+'\n数据指纹 '+r.dataset_fingerprint;$('limits').replaceChildren();for(const text of ['明确股票池存在回溯选择与幸存者偏差，不能代表全市场。','使用当前复权经济价格；不等于历史券商原始价格或实际股数。','未纳入基本面、新闻、财报日历、盘中流动性与动态买卖价差。','模拟费用与滑点固定，现金利息为0；结果不是盈利承诺。'])el($('limits'),'p',text,'fineprint');
 const a=state.analysis;$('analysisScope').textContent='以下 Codex 分析基于 '+r.config.backtest_start+' 至 '+r.config.backtest_end+' 原始研究；未将新增的年度模拟结果冒充为已完成的 AI 评审。';
 if(a?.status==='completed_analysis'&&a.source_run_id===r.run_id){$('aiSummary').textContent=a.analysis.summary_cn;$('aiFindings').replaceChildren();for(const f of a.analysis.findings){const item=el($('aiFindings'),'div',f.text_cn,'ai-finding');el(item,'small','证据：'+f.evidence_refs.join(' · '))}}else $('aiSummary').textContent='此研究尚无已归档的 Codex 分析。';
}
function renderComparisons(){$('comparisonRows').replaceChildren();for(const c of state.paper?.replays?.cases||[]){const tr=tableRow($('comparisonRows'),[c.label,pct(c.metrics.strategy.total_return,true),pct(c.metrics.benchmark.total_return,true),pct(-c.metrics.strategy.max_drawdown),pct(c.double_cost_metrics.strategy.total_return,true),c.orders.length+' 条']);tr.children[1].className=c.metrics.strategy.total_return>=0?'positive':'negative'}}
async function load(){try{const [study,paper,analysis,observer]=await Promise.allSettled([read('/research/price-only/latest'),read('/research/paper/overview'),read('/research/price-only/analysis',true),read('/observer/status',true)]);if(study.status==='fulfilled')state.study=study.value;if(paper.status==='fulfilled')state.paper=paper.value;else throw paper.reason;if(analysis.status==='fulfilled')state.analysis=analysis.value;if(observer.status==='fulfilled')state.observer=observer.value;
 const keys=state.paper?.replays?.cases||[];if(!keys.find(c=>c.key===state.key))state.key=keys[0]?.key;const select=$('scenario');select.replaceChildren();for(const c of keys){const opt=el(select,'option',c.label);opt.value=c.key;opt.selected=c.key===state.key}if(state.observer?.password_required===false)$('accessBadge').textContent='本机免密 · 只读';
 renderForward();renderStudy();renderComparisons();if(!state.playing)renderPortfolio();$('updatedAt').textContent='视图更新 '+new Date().toLocaleTimeString('zh-CN');
 }catch(e){$('sourceNotice').textContent='读取失败：'+e.message+'。请检查本机观察服务。'}}
$('modeReplay').addEventListener('click',()=>setMode('replay'));$('modeForward').addEventListener('click',()=>setMode('forward'));$('scenario').addEventListener('change',e=>{stop();state.key=e.target.value;state.head=null;renderPortfolio()});$('refresh').addEventListener('click',load);
$('playhead').addEventListener('input',e=>{stop();state.head=Number(e.target.value);renderPortfolio()});$('play').addEventListener('click',()=>{if(state.playing){stop();return}const n=currentCase()?.equity_curve.length||0;if(!n)return;if(state.head>=n-1)state.head=0;$('play').textContent='Ⅱ 暂停回放';state.playing=setInterval(()=>{state.head++;renderPortfolio();if(state.head>=n-1)stop()},180)});
for(const b of $('ranges').querySelectorAll('button'))b.addEventListener('click',()=>{state.range=b.dataset.range;for(const x of $('ranges').querySelectorAll('button'))x.classList.toggle('selected',x===b);drawCharts()});for(const id of ['showStrategy','showSpy','show80'])$(id).addEventListener('change',()=>drawCharts());
for(const link of document.querySelectorAll('nav a'))link.addEventListener('click',()=>{document.querySelectorAll('nav a').forEach(a=>a.classList.toggle('active',a===link))});
new ResizeObserver(()=>drawCharts()).observe($('equityChart').parentElement);setInterval(()=>{$('clock').textContent=new Date().toLocaleString('zh-CN',{hour12:false})},1000);setInterval(load,60000);load();
