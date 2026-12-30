const fs=require('fs');
const profiles={window_sentiment:'cbbb40d2-7a0a-4855-ab7a-94f3c9d4d3c4',sentiment_reviews:'bf7b2788-c8b5-4859-90c9-d11468ea1313',silver_products:'705fb3a6-2864-4e71-a166-aed41eb3dece',silver_reviews:'e22edba6-4604-4652-9428-e867cc8b50cf',bronze_products:'593d75bc-02c2-4365-bb40-0e1d02ec7325',bronze_reviews:'e25d2392-8764-4fb4-86b2-11b9eb4c509b'};
(async()=>{const data={};await Promise.all(Object.entries(profiles).map(async([name,id])=>{
 const html=await(await fetch('http://localhost:4040/StreamingQuery/statistics/?id='+id)).text();
 fs.writeFileSync('data/bench/optimization/baseline-'+name+'.html',html);
 const batches=JSON.parse(html.match(/var v4 = (\[[\s\S]*?\]);/)[1]);
 const ops=JSON.parse(html.match(/var v5 = (\[[\s\S]*?\]);/)[1].replace(/([{,]\s*)x\s*:/g,'$1"x":'));
 data[name]={batch_durations_ms:batches.map(x=>x.y),operations:ops};
}));fs.writeFileSync('data/bench/optimization/baseline-profile.json',JSON.stringify(data,null,2));console.log(JSON.stringify(Object.fromEntries(Object.entries(data).map(([name,d])=>[name,d.batch_durations_ms])),null,2));})().catch(e=>{console.error(e);process.exitCode=1});
