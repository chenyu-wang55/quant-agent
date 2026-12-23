"""Read-only real research dashboard. No execution or analysis-trigger controls."""
from fastapi import APIRouter
from fastapi.responses import HTMLResponse

router = APIRouter(tags=["price-research-dashboard"])

PAGE = """<!doctype html><html lang="zh-CN"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>真实选股 · 回测 · Codex</title>
<style>
body{font:16px/1.7 system-ui,sans-serif;background:#f5f7fb;color:#172638;margin:0}
main{max-width:1180px;margin:auto;padding:28px}a{color:#245baf}h1{margin-bottom:4px}
section{background:white;border:1px solid #dde4ed;border-radius:12px;padding:22px;margin:20px 0}
table{border-collapse:collapse;width:100%;font-size:14px}td,th{text-align:left;padding:9px;border-bottom:1px solid #e5eaf0}
.scroll{overflow:auto}.muted{color:#55677e}.warning{background:#fff6db;padding:14px;border-radius:8px}
svg{width:100%;height:260px}pre{white-space:pre-wrap;word-break:break-all;font-size:12px}
li{margin:10px 0}h3{margin-bottom:4px}small{color:#55677e}button{padding:8px 16px;cursor:pointer}
</style><main><a href="/dashboard">← 系统看板</a>
<h1>真实选股 · 回测 · Codex</h1><p class="muted">20只明确股票池的日频技术研究</p>
<p class="warning">股票池存在回溯选择和幸存者偏差。结果用于研究，不生成订单。Codex 解读以回测证据为依据。</p>
<button id="refresh">刷新报告</button><p id="status" role="status">正在读取研究报告…</p>
<div id="report" hidden>
<section><h2>研究来源</h2><p id="source"></p><pre id="identity"></pre>
<p><a href="/research/price-only/files/report.md">研究报告</a> ·
<a href="/research/price-only/files/report.json">完整 JSON</a> ·
<a href="/research/price-only/files/equity.csv">每日净值 CSV</a> ·
<a href="/research/price-only/files/trades.csv">模拟成交 CSV</a></p></section>
<section><h2>历史回测</h2><p id="window"></p><div class="scroll"><table><thead>
<tr><th>指标</th><th>策略</th><th>SPY</th></tr></thead><tbody id="metrics"></tbody></table></div>
<p class="muted">净值：蓝色为策略，灰色为 SPY；初始资金归一化为1。</p>
<svg id="curve" viewBox="0 0 1000 260" role="img" aria-label="策略和SPY历史净值曲线"></svg>
<h3>时间分段与成本压力</h3><div class="scroll"><table><tbody id="segments"></tbody></table></div></section>
<section><h2 id="selectionTitle">最近一期规则选股</h2><p id="selectionMeta"></p><div class="scroll"><table>
<thead><tr><th>股票</th><th>板块</th><th>规则分</th><th>63日超额</th><th>目标权重</th><th>筛选原因</th></tr></thead>
<tbody id="candidates"></tbody></table></div></section>
<section><h2>Codex 研究分析</h2><p id="analysisStatus"></p><div id="analysis"></div></section>
<section><h2>覆盖限制</h2><ul id="limits"></ul></section></div></main>
<script>
const $=id=>document.getElementById(id), pct=x=>(100*x).toFixed(2)+'%';
const reasons={benchmark_below_ma200:'SPY低于200日均线',trend_filter_failed:'趋势条件未满足',
 relative_strength_not_positive:'63日超额动量不为正',volatility_above_60pct:'波动率超过60%',
 portfolio_sector_or_gross_limit:'受板块或总仓位上限约束'};
const limitations=['股票池回溯选定，存在选择与幸存者偏差','板块标签为固定研究假设，未核实历史时点',
 '使用当前复权版本，无法证明历史时点可获取的版本','复权价格与模拟单位不等于当时券商原始价格和股数',
 '未纳入基本面、新闻、财报日历及买卖价差','固定规则基线，没有参数搜索或胜率校准',
 '无风险利率设为0，现金不计息','开盘成交采用固定成本，未模拟盘中流动性',
 '卖出成交腿的统计不等于独立完整交易统计'];
function line(parent,tag,text){const e=document.createElement(tag);e.textContent=text;parent.append(e);return e}
function row(parent,values){const tr=document.createElement('tr');values.forEach(v=>line(tr,'td',String(v)));parent.append(tr)}
function plot(points,initial){const svg=$('curve');svg.replaceChildren();if(!points.length)return;
 const values=points.flatMap(p=>[p.equity/initial,p.benchmark_equity/initial]);
 const lo=Math.min(1,...values),hi=Math.max(...values),span=hi-lo||1;
 for(const [field,color] of [['equity','#245baf'],['benchmark_equity','#8592a6']]){
  const e=document.createElementNS('http://www.w3.org/2000/svg','polyline');
  e.setAttribute('points',points.map((p,i)=>[20+960*i/Math.max(1,points.length-1),240-220*(p[field]/initial-lo)/span].join(',')).join(' '));
  e.setAttribute('fill','none');e.setAttribute('stroke',color);e.setAttribute('stroke-width','2');svg.append(e);
 }
}
async function load(){
 $('report').hidden=true;$('status').textContent='正在读取研究报告…';
 try{const response=await fetch('/research/price-only/latest');if(!response.ok)throw Error('研究接口返回 '+response.status);
 const s=await response.json(), r=s.historical_report||s, stale=s.status==='stale';
 if(r.status!=='completed_research'){$('status').textContent='研究状态：'+s.status+(s.reason?'；'+s.reason:'');return}
 $('status').textContent=stale?'数据已过期：以下为历史研究，当前选股尚未更新。':'真实研究已完成；数据截止 '+r.selection.data_date;
 $('report').hidden=false;$('source').textContent='来源：'+r.source_kind+'；股票池 '+Object.keys(r.config.securities).length+' 只；决策时点 '+r.selection.decision_at;
 $('identity').textContent='研究编号：'+r.run_id+'\\n数据指纹：'+r.dataset_fingerprint;
 $('window').textContent=r.config.backtest_start+' 至 '+r.config.backtest_end+'；初始资金 $'+r.config.initial_cash.toLocaleString()+'；单边费用及滑点 '+(r.config.transaction_cost_bps+r.config.slippage_bps)+' bps';
 $('metrics').replaceChildren();for(const [label,key] of [['累计收益','total_return'],['年化收益','annualized_return'],['最大回撤','max_drawdown'],['年化波动','annualized_volatility']])row($('metrics'),[label,pct(r.backtest.strategy[key]),pct(r.backtest.benchmark[key])]);
 row($('metrics'),['Sharpe（无风险利率0）',r.backtest.strategy.sharpe_zero_risk_free.toFixed(3),r.backtest.benchmark.sharpe_zero_risk_free.toFixed(3)]);
 plot(r.backtest.equity_curve,r.config.initial_cash);$('segments').replaceChildren();row($('segments'),['分段 / 成本','策略年化','SPY年化','策略回撤']);
 for(const [name,v] of Object.entries({...r.backtest.segments,...r.cost_stress}))row($('segments'),[name,pct(v.strategy.annualized_return),pct(v.benchmark.annualized_return),pct(v.strategy.max_drawdown)]);
 $('selectionTitle').textContent=stale?'历史规则选股（已过期）':'最近一期规则选股';
 $('selectionMeta').textContent='行情日期 '+r.selection.data_date+'；'+(r.selection.market_regime==='risk_off'?'SPY低于200日均线，保持空仓':'市场趋势条件通过')+'；选中 '+r.selection.selected_count+' 只；现金 '+pct(r.selection.cash_weight)+'；规则分不是概率。';
 $('candidates').replaceChildren();for(const c of r.selection.candidates)row($('candidates'),[c.ticker,c.sector,c.rule_score.toFixed(4),pct(c.relative_strength_63d),pct(c.target_weight),c.reasons.map(v=>reasons[v]||v).join('；')||'通过规则']);
 $('limits').replaceChildren();r.limitations.forEach((v,i)=>line($('limits'),'li',limitations[i]||v));
 $('analysis').replaceChildren();$('analysisStatus').textContent='正在读取 Codex 分析…';
 try{const ar=await fetch('/research/price-only/analysis');if(!ar.ok)throw Error('分析接口返回 '+ar.status);const a=await ar.json();
 if(a.status!=='completed_analysis'){$('analysisStatus').textContent='Codex 状态：'+a.status;return}
 if(a.source_run_id!==r.run_id)throw Error('分析与研究编号不匹配');
 $('analysisStatus').textContent='完成于 '+a.generated_at+'；'+a.cli_version+'；仅为 AI 研究解读。';
 line($('analysis'),'p',a.analysis.summary_cn);
 for(const [title,key] of [['回测观察','findings'],['候选解读','candidate_reviews'],['风险','risks'],['后续研究','next_steps']]){
 line($('analysis'),'h3',title);const ul=line($('analysis'),'ul','');for(const v of a.analysis[key]){
 const li=line(ul,'li',(v.ticker?v.ticker+'：':'')+v.text_cn);line(li,'small','证据：'+v.evidence_refs.join(', '));}}
 }catch(e){$('analysisStatus').textContent='Codex 分析不可用：'+e.message}
 }catch(e){$('status').textContent='读取失败：'+e.message}
}
$('refresh').addEventListener('click',load);load();
</script></html>"""


@router.get("/dashboard/price-research", response_class=HTMLResponse)
def price_research_page() -> str:
    return PAGE
