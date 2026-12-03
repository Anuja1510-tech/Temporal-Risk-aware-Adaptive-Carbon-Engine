const wsState={id:localStorage.getItem('traceWorkspaceId')||'',tasks:[],workloadMapping:{},carbonMapping:{},fileName:'',carbonFileName:'',result:null,carbonRecords:[]};
const ws$=id=>document.getElementById(id);
const escHtml=value=>String(value??'').replace(/[&<>"']/g,ch=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
const fmtNum=(v,d=2)=>v===null||v===undefined||!Number.isFinite(Number(v))?'—':Number(v).toLocaleString(undefined,{maximumFractionDigits:d});
async function wsApi(path,options={}){
  const response=await fetch(path,{cache:'no-store',...options,headers:{'Content-Type':'application/json',...(options.headers||{})}});
  const type=response.headers.get('content-type')||'';
  const payload=type.includes('json')?await response.json():await response.text();
  if(!response.ok)throw new Error(payload?.error||`Request failed (${response.status})`);
  return payload;
}
function setStatus(id,message,error=false){const el=ws$(id);if(el){el.textContent=message;el.classList.toggle('error',error);}}
function rememberWorkspace(id){wsState.id=id;localStorage.setItem('traceWorkspaceId',id);}
function localIso(value){if(!value)return '';const d=new Date(value);return Number.isNaN(d.getTime())?String(value):d.toLocaleString();}
function toBase64(file){return new Promise((resolve,reject)=>{const reader=new FileReader();reader.onload=()=>resolve(String(reader.result).split(',')[1]);reader.onerror=()=>reject(new Error('Could not read selected file'));reader.readAsDataURL(file);});}
function mappingControls(hostId,fields,columns,current={}){
  const host=ws$(hostId);if(!host)return;
  const items=Object.entries(fields);
  host.innerHTML=items.map(([key,label])=>`<label>${label}<select data-map-field="${key}"><option value="">Choose column</option>${columns.map(column=>`<option value="${escHtml(column)}" ${current[key]===column?'selected':''}>${escHtml(column)}</option>`).join('')}</select></label>`).join('');
  host.querySelectorAll('[data-map-field]').forEach(select=>select.addEventListener('change',()=>{const target=hostId==='workload-mapping'?wsState.workloadMapping:wsState.carbonMapping;target[select.dataset.mapField]=select.value;}));
}
async function inspectSelected(inputId,inspectPath,statusId,mappingId,fields,isCarbon=false){
  const file=ws$(inputId)?.files?.[0];if(!file){setStatus(statusId,'Select a file first.',true);return;}
  if(file.size>10*1024*1024){setStatus(statusId,'File exceeds the 10 MB upload limit.',true);return;}
  const extension=file.name.split('.').pop().toLowerCase();if(!['csv','xlsx','xls'].includes(extension)){setStatus(statusId,'Choose a CSV, XLSX, or XLS file.',true);return;}
  try{
    setStatus(statusId,'Inspecting file…');
    const body={filename:file.name,content_base64:await toBase64(file)};
    const info=await wsApi(inspectPath,{method:'POST',body:JSON.stringify(body)});
    if(isCarbon){wsState.carbonFileName=file.name;wsState._carbonBase64=body.content_base64;wsState.carbonMapping=info.auto_mapping||{};}
    else{wsState.fileName=file.name;wsState._workloadBase64=body.content_base64;wsState.workloadMapping=info.auto_mapping||{};}
    mappingControls(mappingId,fields,info.columns,isCarbon?wsState.carbonMapping:wsState.workloadMapping);
    setStatus(statusId,`${info.row_count} rows · columns detected. Check mappings, then inspect again to load.`);
  }catch(error){setStatus(statusId,error.message,true);}
}
async function uploadWorkload(){
  if(!wsState._workloadBase64){await inspectSelected('workload-file','/api/workloads/inspect','workload-upload-status','workload-mapping',workloadFields);return;}
  try{
    setStatus('workload-upload-status','Validating workload…');
    const response=await wsApi('/api/workloads/upload',{method:'POST',body:JSON.stringify({filename:wsState.fileName,content_base64:wsState._workloadBase64,mapping:wsState.workloadMapping})});
    rememberWorkspace(response.workspace_id);wsState.tasks=(await wsApi(`/api/workloads?workspace_id=${encodeURIComponent(wsState.id)}`)).tasks;
    renderTasks();const defaulted=wsState.tasks.filter(task=>task.cpu_cores_defaulted).length;setStatus('workload-upload-status',`${response.valid_count} valid tasks loaded; ${response.invalid_count} invalid rows reported. ${defaulted} tasks without CPU values use the visible 1-core default.`+(response.errors?.length?` First issue: row ${response.errors[0].row} · ${response.errors[0].error}`:''),!!response.invalid_count);
    wsState._workloadBase64='';
  }catch(error){setStatus('workload-upload-status',error.message,true);}
}
const workloadFields={task_id:'Task ID',task_name:'Task name',arrival_time:'Arrival time',duration_seconds:'Duration (seconds)',deadline:'Deadline',energy_kwh:'Energy (kWh)',cpu_cores:'CPU cores',gpu_requirement:'GPU requirement',memory_requirement:'Memory requirement',resource_id:'Resource ID',dependencies:'Dependencies',max_delay_seconds:'Maximum delay (seconds)',priority:'Priority',original_start:'Original start',original_end:'Original end',status:'Status'};
const carbonFields={timestamp:'Timestamp',carbon_intensity:'Carbon intensity'};
ws$('workload-upload')?.addEventListener('click',()=>uploadWorkload());
ws$('workload-file')?.addEventListener('change',()=>{wsState._workloadBase64='';inspectSelected('workload-file','/api/workloads/inspect','workload-upload-status','workload-mapping',workloadFields);});
ws$('carbon-file')?.addEventListener('change',()=>{wsState._carbonBase64='';inspectSelected('carbon-file','/api/carbon-data/inspect','carbon-upload-status','carbon-mapping',carbonFields,true);});
ws$('carbon-upload')?.addEventListener('click',async()=>{
  if(!wsState._carbonBase64){await inspectSelected('carbon-file','/api/carbon-data/inspect','carbon-upload-status','carbon-mapping',carbonFields,true);return;}
  if(!wsState.id){setStatus('carbon-upload-status','Load or save a workload before attaching carbon data.',true);return;}
  try{
    setStatus('carbon-upload-status','Validating carbon timestamps and units…');
    const info=await wsApi('/api/carbon-data/upload',{method:'POST',body:JSON.stringify({workspace_id:wsState.id,filename:wsState.carbonFileName,content_base64:wsState._carbonBase64,mapping:wsState.carbonMapping,unit:ws$('carbon-unit').value})});
    wsState._carbonBase64='';wsState.carbonRecords=info.records||[];
    ws$('carbon-summary').innerHTML=`<div class="metric-grid"><div><b>${fmtNum(info.record_count,0)}</b><span>hourly records</span></div><div><b>${fmtNum(info.historical_observations,0)}</b><span>historical observations</span></div><div><b>${fmtNum(info.future_scenario_records,0)}</b><span>future scenario records</span></div></div><p>Converted to ${escHtml(info.unit)}. Timestamps must be unique and continuous hourly records.</p><p>${info.future_scenario_records?'Future values are available as explicit scenario inputs.':'This file contains no future scenario values; scheduling with it is blocked.'}</p>`;
    setStatus('carbon-upload-status',`Validated ${info.record_count} records. ${info.future_scenario_records} are future-dated.`,!info.future_scenario_records);
  }catch(error){setStatus('carbon-upload-status',error.message,true);}
});

function renderTasks(){
  ws$('task-count').textContent=wsState.tasks.length;
  if(!wsState.tasks.length){ws$('workload-table').innerHTML='<div class="empty-state">No tasks loaded yet.</div>';return;}
  const rows=wsState.tasks.map((task,index)=>`<tr><td>${escHtml(task.task_id)}</td><td>${escHtml(task.task_name)}</td><td>${escHtml(localIso(task.arrival_time))}</td><td>${fmtNum(task.duration_seconds,2)}</td><td>${escHtml(localIso(task.deadline))}</td><td>${fmtNum(task.energy_kwh,4)}</td><td>${fmtNum(task.cpu_cores,2)}</td><td>${escHtml(task.resource_id||'—')}</td><td><button data-edit-task="${index}" type="button" class="inline-button">Edit</button> <button data-delete-task="${index}" type="button" class="inline-button danger">Delete</button></td></tr>`).join('');
  ws$('workload-table').innerHTML=`<table class="data-table"><thead><tr><th>ID</th><th>Name</th><th>Arrival (UTC)</th><th>Duration (s)</th><th>Deadline</th><th>Energy (kWh)</th><th>CPU</th><th>Resource</th><th>Actions</th></tr></thead><tbody>${rows}</tbody></table>`;
  ws$('workload-table').querySelectorAll('[data-edit-task]').forEach(button=>button.addEventListener('click',()=>editTask(Number(button.dataset.editTask))));
  ws$('workload-table').querySelectorAll('[data-delete-task]').forEach(button=>button.addEventListener('click',()=>{wsState.tasks.splice(Number(button.dataset.deleteTask),1);renderTasks();}));
}
let editingTaskIndex=null;
function editTask(index){const task=wsState.tasks[index];editingTaskIndex=index;for(const key of ['task_id','task_name','arrival_time','duration_seconds','deadline','energy_kwh','cpu_cores','resource_id','max_delay_seconds','dependencies','gpu_requirement','memory_requirement']){const field=ws$('task-form').elements[key];if(!field)continue;let value=task[key]??'';if(['arrival_time','deadline'].includes(key))value=String(value).slice(0,16);field.value=value;}ws$('task-form').querySelector('[type="submit"]').textContent='Update task';ws$('task-cancel-edit').hidden=false;}
function resetTaskForm(){editingTaskIndex=null;ws$('task-form').reset();ws$('task-form').elements.cpu_cores.value='1';ws$('task-form').querySelector('[type="submit"]').textContent='Add task';ws$('task-cancel-edit').hidden=true;}
ws$('task-form')?.addEventListener('submit',event=>{event.preventDefault();const form=Object.fromEntries(new FormData(event.currentTarget));const task={...form,duration_seconds:Number(form.duration_seconds),energy_kwh:Number(form.energy_kwh),cpu_cores:Number(form.cpu_cores||1)};for(const key of ['max_delay_seconds','gpu_requirement','memory_requirement']){if(form[key]!=='')task[key]=Number(form[key]);else delete task[key];}for(const key of ['resource_id','dependencies'])if(form[key]==='')delete task[key];task.arrival_time=task.arrival_time.length===16?`${task.arrival_time}:00Z`:task.arrival_time;task.deadline=task.deadline.length===16?`${task.deadline}:00Z`:task.deadline;if(editingTaskIndex===null)wsState.tasks.push(task);else wsState.tasks[editingTaskIndex]=task;renderTasks();resetTaskForm();});
ws$('task-cancel-edit')?.addEventListener('click',resetTaskForm);
ws$('task-save')?.addEventListener('click',async()=>{try{if(!wsState.tasks.length)throw new Error('Add at least one valid task before saving.');const response=await wsApi('/api/workloads/manual',{method:'POST',body:JSON.stringify({workspace_id:wsState.id||undefined,tasks:wsState.tasks})});rememberWorkspace(response.workspace_id);wsState.tasks=response.tasks;renderTasks();setStatus('task-save-status',`Saved ${response.valid_count} tasks to this workspace.`);}catch(error){setStatus('task-save-status',error.message,true);}});
ws$('task-reset')?.addEventListener('click',async()=>{if(wsState.id){try{await wsApi(`/api/workloads?workspace_id=${encodeURIComponent(wsState.id)}`,{method:'DELETE'});}catch(error){setStatus('task-save-status',error.message,true);return;}}wsState.tasks=[];renderTasks();setStatus('task-save-status','Workload reset.');});
ws$('carbon-mode')?.addEventListener('change',event=>{if(event.target.value==='trace_forecast')setStatus('carbon-upload-status','TRACE mode uses the existing historical IN-WE rolling forecast replay.');});

async function runTrace(){
  if(!wsState.id){setStatus('run-status','Save or upload a workload first.',true);return;}
  const resourceMode=ws$('resource-mode').value;let resources=[];
  if(resourceMode==='multi'){try{resources=JSON.parse(ws$('resources-json').value);if(!Array.isArray(resources))throw new Error('Resource definitions must be a JSON array.');}catch(error){setStatus('run-status',`Invalid resource definitions: ${error.message}`,true);return;}}
  const button=ws$('run-trace');button.disabled=true;setStatus('run-status','Running both FIFO baseline and TRACE through the event scheduler…');
  try{
    wsState.result=await wsApi('/api/scheduler/run',{method:'POST',body:JSON.stringify({workspace_id:wsState.id,config:{carbon_mode:ws$('carbon-mode').value,resource_mode:resourceMode,resources,cpu_capacity:Number(ws$('cpu-capacity-user').value),max_delay_seconds:Number(ws$('max-delay-user').value),forecast_horizon:Number(ws$('forecast-horizon-user').value),risk_weight:Number(ws$('risk-weight-user').value),power_per_core_watts:Number(ws$('power-user').value)}})});
    renderRun();setStatus('run-status',`Run ${wsState.result.run_id} completed. Schedule, analytics, and validation are ready.`);
  }catch(error){setStatus('run-status',error.message,true);}finally{button.disabled=false;}
}
ws$('run-trace')?.addEventListener('click',runTrace);
ws$('resource-mode')?.addEventListener('change',event=>{ws$('resource-definitions-label').hidden=event.target.value!=='multi';});
function card(label,value,caption=''){return `<article class="metric-card"><small>${escHtml(label)}</small><b>${escHtml(value)}</b><span>${escHtml(caption)}</span></article>`;}
function renderRun(){
  const result=wsState.result;if(!result)return;
  renderGantt();
  renderCarbonForecast(result);
  const a=result.analytics.trace,b=result.analytics.fifo,comparison=result.comparison||{};
  const carbon=result.carbon_timeline||[],values=carbon.map(row=>Number(row.carbon_intensity)).filter(Number.isFinite),lo=Math.min(...values),hi=Math.max(...values),coords=carbon.map((row,index)=>`${values.length>1?index/(values.length-1)*600:0},${95-(Number(row.carbon_intensity)-lo)/(hi-lo||1)*80}`).join(' ');
  const decisionRows=Object.entries(a.decision_counts||{}).map(([name,count])=>`<tr><td>${escHtml(name)}</td><td>${fmtNum(count,0)}</td></tr>`).join('');
  const emissionWidth=Math.max(1,Math.abs(Number(comparison.original_common_emissions_g||0)),Math.abs(Number(comparison.optimized_common_emissions_g||0)));
  const taskRows=(result.schedules.trace||[]).slice(0,150).map(row=>{const original=(result.schedules.fifo||[]).find(item=>item.task_id===row.task_id);return `<tr><td>${escHtml(row.task_id)} · ${escHtml(row.task_name)}</td><td>${escHtml(row.decision)}</td><td>${fmtNum(row.delay_seconds,1)}</td><td>${fmtNum(original?.independent_emissions_g_co2e,4)}</td><td>${fmtNum(row.independent_emissions_g_co2e,4)}</td></tr>`}).join('');
  ws$('run-analytics').innerHTML=`<div class="metric-grid">${card('FIFO emissions · shared tasks',`${fmtNum(comparison.original_common_emissions_g,3)} g CO2e`,`${fmtNum(comparison.shared_completed_tasks,0)} shared completed tasks`)}${card('TRACE emissions · shared tasks',`${fmtNum(comparison.optimized_common_emissions_g,3)} g CO2e`,'Same task IDs and submitted energy')}${card('Emissions avoided',`${fmtNum(comparison.absolute_emissions_avoided_g,3)} g CO2e`,`${fmtNum(comparison.percentage_emissions_reduction,2)}% on the shared task set`)}${card('TRACE energy',`${fmtNum(a.energy_kwh,5)} kWh`,'Sum of submitted task energy')}</div><div class="detail-grid"><article class="detail-panel"><h3>Original versus optimized emissions</h3><div class="emissions-compare"><label>FIFO · shared tasks<i style="width:${Math.max(1,Number(comparison.original_common_emissions_g||0)/emissionWidth*100)}%"></i><b>${fmtNum(comparison.original_common_emissions_g,3)} g</b></label><label>TRACE · shared tasks<i style="width:${Math.max(1,Number(comparison.optimized_common_emissions_g||0)/emissionWidth*100)}%"></i><b>${fmtNum(comparison.optimized_common_emissions_g,3)} g</b></label></div><h3>Carbon intensity · ${escHtml(result.carbon_unit)}</h3><svg class="carbon-sparkline" viewBox="0 0 600 100" role="img" aria-label="Supplied carbon intensity timeline"><polyline points="${coords}" fill="none" stroke="#668b5e" stroke-width="2.5"/></svg><p>${escHtml(carbon[0]?.timestamp||'')} to ${escHtml(carbon.at(-1)?.timestamp||'')} · ${carbon.length} records · ${escHtml(result.carbon_provenance)}</p></article><article class="detail-panel"><h3>Task and scheduling metrics</h3><div class="table-wrap"><table class="data-table"><tbody><tr><th>Total tasks</th><td>${fmtNum(a.tasks_total,0)}</td></tr><tr><th>Scheduled</th><td>${fmtNum(a.scheduled,0)}</td></tr><tr><th>Pending</th><td>${fmtNum(a.pending,0)}</td></tr><tr><th>Rescheduled</th><td>${fmtNum(a.rescheduled,0)}</td></tr><tr><th>Retained at release</th><td>${fmtNum(a.retained,0)}</td></tr><tr><th>Average shift</th><td>${fmtNum(a.average_shift_seconds,1)} seconds</td></tr><tr><th>Deadline compliance</th><td>${fmtNum(a.deadline_compliance_percent,1)}%</td></tr><tr><th>CPU utilization</th><td>${fmtNum(a.cpu_utilization_percent,1)}%</td></tr></tbody></table></div><h3>TRACE decision counts</h3><table class="data-table"><tbody>${decisionRows}</tbody></table></article></div><article class="detail-panel"><h3>Task-level decision and emissions comparison</h3><div class="table-wrap"><table class="data-table"><thead><tr><th>Task</th><th>TRACE decision</th><th>Shift (s)</th><th>FIFO emissions (g)</th><th>TRACE emissions (g)</th></tr></thead><tbody>${taskRows}</tbody></table></div>${result.schedules.trace.length>150?`<p>Showing 150 of ${fmtNum(result.schedules.trace.length,0)} tasks.</p>`:''}<a class="sample-link" href="/api/scheduler/export?workspace_id=${encodeURIComponent(result.workspace_id)}">Export TRACE schedule CSV</a></article><p class="subtle-copy">Whole-run emissions can include different completed task populations. The savings comparison above uses only shared completed tasks. Task energy is unchanged by shifting.</p>`;
  const statusName={passed:'Passed',failed:'Failed',not_performed:'Not performed'};
  const lines=Object.entries({...result.validation.trace,memory_capacity:'not_performed',gpu_capacity:'not_performed'}).map(([key,value])=>`<tr><td>${escHtml(key.replaceAll('_',' '))}</td><td><span class="validation-state ${value}">${statusName[value]||value}</span></td></tr>`).join('');
  ws$('run-validation-results').innerHTML=`<article class="detail-panel"><h3>TRACE validation · ${escHtml(result.run_id)}</h3><table class="data-table"><thead><tr><th>Validation</th><th>Status</th></tr></thead><tbody>${lines}</tbody></table><p class="subtle-copy">Emissions are independently recalculated from task energy, scheduled intervals, and the selected carbon series. Forecast evaluation is available only for TRACE historical replay artifacts.</p></article>`;
}
function renderCarbonForecast(result){
  const summary=ws$('carbon-summary');if(!summary)return;
  let host=ws$('carbon-forecast');
  if(!host){host=document.createElement('div');host.id='carbon-forecast';summary.after(host);}
  const carbon=result.carbon_timeline||[],forecast=result.forecast_records||[];
  const plotted=[...carbon.map(row=>({x:Date.parse(row.timestamp),y:Number(row.carbon_intensity)})),...forecast.map(row=>({x:Date.parse(row.timestamp_utc),y:Number(row.predicted_carbon_intensity)}))].filter(point=>Number.isFinite(point.x)&&Number.isFinite(point.y));
  if(!plotted.length){host.innerHTML='<div class="empty-state">No carbon timeline or forecast records are available.</div>';return;}
  const xMin=Math.min(...plotted.map(point=>point.x)),xMax=Math.max(...plotted.map(point=>point.x)),yMin=Math.min(...plotted.map(point=>point.y),...forecast.map(row=>Number(row.lower_bound)).filter(Number.isFinite)),yMax=Math.max(...plotted.map(point=>point.y),...forecast.map(row=>Number(row.upper_bound)).filter(Number.isFinite));
  const x=value=>35+(value-xMin)/(xMax-xMin||1)*550,y=value=>95-(value-yMin)/(yMax-yMin||1)*75;
  const observations=carbon.filter(row=>row.record_type!=='future_scenario');
  const sample=observations.filter((_,index)=>index%Math.max(1,Math.ceil(observations.length/120))===0||index===observations.length-1);
  const actual=sample.map(row=>`${x(Date.parse(row.timestamp))},${y(Number(row.carbon_intensity))}`).join(' ');
  const scenario=carbon.filter(row=>row.record_type==='future_scenario').map(row=>`${x(Date.parse(row.timestamp))},${y(Number(row.carbon_intensity))}`).join(' ');
  const prediction=forecast.map(row=>`${x(Date.parse(row.timestamp_utc))},${y(Number(row.predicted_carbon_intensity))}`).join(' ');
  const intervals=forecast.map(row=>{const xx=x(Date.parse(row.timestamp_utc));return `<line x1="${xx}" y1="${y(Number(row.lower_bound))}" x2="${xx}" y2="${y(Number(row.upper_bound))}" stroke="#d6b46f" stroke-width="5" opacity=".5"><title>${escHtml(row.horizon_hours)} h · ${fmtNum(row.lower_bound,1)}–${fmtNum(row.upper_bound,1)} gCO2e/kWh</title></line>`}).join('');
  const counts=carbon.reduce((out,row)=>(out[row.record_type]=(out[row.record_type]||0)+1,out),{});
  const table=forecast.map(row=>`<tr><td>${escHtml(row.forecast_origin_utc||'')}</td><td>${escHtml(row.timestamp_utc||'')}</td><td>${fmtNum(row.horizon_hours,0)} h</td><td>${fmtNum(row.predicted_carbon_intensity,1)}</td><td>${fmtNum(row.lower_bound,1)}–${fmtNum(row.upper_bound,1)}</td></tr>`).join('');
  summary.innerHTML=`<p>${escHtml(result.carbon_provenance)}</p><p>${Object.entries(counts).map(([name,count])=>`${fmtNum(count,0)} ${escHtml(name.replaceAll('_',' '))}`).join(' · ')}</p>`;
  host.className='forecast-detail';host.innerHTML=`<h3>Carbon timeline and selected forecast</h3><div class="chart-legend"><span><i class="legend-line observed"></i>Historical observations</span>${scenario?'<span><i class="legend-line scenario"></i>Future scenario values</span>':''}<span><i class="legend-line forecast"></i>Selected forecast</span><span><i class="legend-band"></i>Forecast interval</span></div><svg class="carbon-sparkline" viewBox="0 0 600 110" role="img" aria-label="Carbon timeline and forecast intervals"><line x1="35" y1="95" x2="585" y2="95" stroke="#e5ebe3"/>${intervals}<polyline points="${actual}" fill="none" stroke="#648b5d" stroke-width="2"/>${scenario?`<polyline points="${scenario}" fill="none" stroke="#6a9da0" stroke-width="2.2"/>`:''}<polyline points="${prediction}" fill="none" stroke="#c39448" stroke-width="2.5" stroke-dasharray="5 4"/></svg><p>${escHtml(result.carbon_provenance)}</p>${forecast.length?`<div class="table-wrap"><table class="data-table"><thead><tr><th>Origin</th><th>Target</th><th>Lead</th><th>Prediction (g/kWh)</th><th>Interval (g/kWh)</th></tr></thead><tbody>${table}</tbody></table></div><p class="subtle-copy">Uploaded-scenario intervals have zero width when no uncertainty is supplied; that does not represent calibrated certainty.</p>`:'<p class="subtle-copy">No forecast records were available for this run.</p>'}`;
}
function ganttPanel(title,rows,carbonStart){
  const scheduled=rows.filter(row=>row.task_status==='executed'&&row.scheduled_start_time!==''&&row.scheduled_start_time!==null);
  if(!scheduled.length)return `<article class="gantt-panel"><h3>${title}</h3><div class="empty-state">No tasks were scheduled.</div></article>`;
  const min=Math.min(...scheduled.map(row=>Number(row.scheduled_start_time))),max=Math.max(...scheduled.map(row=>Number(row.scheduled_end_time))),range=Math.max(1,max-min);
  const chartRows=rows.slice(0,250).map(row=>{
    const okay=row.task_status==='executed'&&row.scheduled_start_time!=='';
    const left=okay?(Number(row.scheduled_start_time)-min)/range*100:0,width=okay?Math.max(.8,(Number(row.scheduled_end_time)-Number(row.scheduled_start_time))/range*100):0;
    const over=okay&&row.deadline_time&&new Date(`${carbonStart}`).getTime()+Number(row.scheduled_end_time)*1000>new Date(row.deadline_time).getTime();
    const label=okay?`${localIso(new Date(new Date(carbonStart).getTime()+Number(row.scheduled_start_time)*1000))} → ${localIso(new Date(new Date(carbonStart).getTime()+Number(row.scheduled_end_time)*1000))}`:'Not scheduled';
    const taskLabel=row.resource_id&&row.resource_id!=='CPU (single pool)'?`${row.resource_id} · ${row.task_name||row.task_id}`:(row.task_name||row.task_id);
    return `<div class="gantt-row"><span title="${escHtml(row.task_id)} · ${escHtml(row.decision)} · ${escHtml(row.commitment_state_at_decision)}">${escHtml(taskLabel)}</span><div class="gantt-track">${okay?`<i class="gantt-bar ${over?'deadline-over':''}" style="left:${left}%;width:${width}%" title="${escHtml(label)} · ${escHtml(row.resource_id||'CPU')} · ${escHtml(row.commitment_state_at_decision)} · ${fmtNum(row.energy_kwh,4)} kWh"></i>`:`<small>${escHtml(row.task_status)} · ${escHtml(row.decision)}</small>`}</div></div>`;
  }).join('');
  return `<article class="gantt-panel"><h3>${title} · ${scheduled.length} scheduled</h3><p>${escHtml(localIso(new Date(new Date(carbonStart).getTime()+min*1000)))} — ${escHtml(localIso(new Date(new Date(carbonStart).getTime()+max*1000)))}</p><div class="gantt-rows">${chartRows}</div>${rows.length>250?`<p>Showing first 250 tasks.</p>`:''}</article>`;
}
function renderGantt(){
  const result=wsState.result;if(!result)return;
  const container=ws$('gantt-chart');if(!container)return;
  container.className='gantt-comparison';
  container.innerHTML=ganttPanel('FIFO generated baseline',result.schedules.fifo,result.carbon_start)+ganttPanel('Optimized schedule · TRACE',result.schedules.trace,result.carbon_start);
  const panels=container.querySelectorAll('.gantt-panel');
  panels.forEach((panel,index)=>panel.hidden=ws$('gantt-strategy')?.value==='trace'?index===0:ws$('gantt-strategy')?.value==='fifo'?index===1:false);
}
ws$('gantt-strategy')?.addEventListener('change',()=>{
  // Keep the comparison view intact; its selector can filter one side for closer inspection.
  const panels=ws$('gantt-chart')?.querySelectorAll('.gantt-panel')||[];
  panels.forEach((panel,index)=>panel.hidden=ws$('gantt-strategy').value==='trace'?index===0:index===1);
});
async function restoreWorkspace(){
  if(!wsState.id)return;
  try{wsState.tasks=(await wsApi(`/api/workloads?workspace_id=${encodeURIComponent(wsState.id)}`)).tasks;renderTasks();}catch{wsState.id='';localStorage.removeItem('traceWorkspaceId');}
  try{wsState.carbonRecords=(await wsApi(`/api/carbon-data?workspace_id=${encodeURIComponent(wsState.id)}`)).records;ws$('carbon-summary').textContent=`${wsState.carbonRecords.length} hourly records attached to this workspace.`;}catch{}
  try{wsState.result=await wsApi(`/api/scheduler/results?workspace_id=${encodeURIComponent(wsState.id)}`);renderRun();}catch{}
}
restoreWorkspace();renderTasks();
