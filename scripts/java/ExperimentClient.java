import java.nio.file.*;
import java.io.*;
import java.util.*;
import com.google.gson.*;
import org.apache.iotdb.session.*;
import org.apache.iotdb.tsfile.read.common.Field;
import org.apache.iotdb.tsfile.file.metadata.enums.*;
import org.apache.iotdb.tsfile.write.record.Tablet;
import org.apache.iotdb.tsfile.write.schema.MeasurementSchema;
import org.apache.iotdb.tsfile.common.conf.TSFileDescriptor;
import org.apache.iotdb.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.iotdb.tsfile.write.writer.TsFileIOWriter;
import org.apache.iotdb.db.query.executor.MathUtils;

/** Experiment-only adapter, linked to the published programs without overlays. */
public final class ExperimentClient {
  static final String DEVICE="root.experiment.d0";
  static final Gson G=new Gson();
  static final java.lang.reflect.Field RPC_FIELD;
  static{try{RPC_FIELD=SessionDataSet.class.getDeclaredField("ioTDBRpcDataSet");RPC_FIELD.setAccessible(true);}catch(Exception e){throw new ExceptionInInitializerError(e);}}
  static long queryId(SessionDataSet rs)throws Exception{return ((org.apache.iotdb.rpc.IoTDBRpcDataSet)RPC_FIELD.get(rs)).queryId;}
  static long progressAt=0;
  static void progress(String activity,long current,long total,String status,boolean completed,boolean force){
    long now=System.nanoTime();if(!force&&!completed&&now-progressAt<500000000L)return;progressAt=now;
    JsonObject event=new JsonObject();event.addProperty("activity",activity);event.addProperty("current",current);
    event.addProperty("total",total);event.addProperty("status",status);event.addProperty("completed",completed);
    System.out.println("EXPERIMENT_PROGRESS:"+G.toJson(event));System.out.flush();
  }
  static int n(JsonObject r,String k){return r.get(k).getAsInt();}
  static String t(JsonObject r,String k){return r.get(k).getAsString();}
  static void matrix(Path file,List<double[]> data)throws Exception{
    try(BufferedWriter w=Files.newBufferedWriter(file)){
      for(double[] a:data){for(int j=0;j<a.length;j++){if(j>0)w.write('\t');w.write(Double.toString(a[j]));}w.newLine();}
    }
  }
  static void labels(Path file,int[] y)throws Exception{
    try(BufferedWriter w=Files.newBufferedWriter(file)){for(int x:y){w.write(Integer.toString(x));w.newLine();}}
  }
  static List<double[]> readMatrix(String file,int l)throws Exception{
    List<double[]> result=new ArrayList<>();
    try(BufferedReader br=Files.newBufferedReader(Paths.get(file))){for(String line;(line=br.readLine())!=null;){
      String[] cells=line.trim().split("\\s+");if(cells.length!=l)throw new IOException("sample width");
      double[] a=new double[l];for(int j=0;j<l;j++)a[j]=Double.parseDouble(cells[j]);result.add(a);
    }}return result;
  }
  static int[] assign(List<double[]> samples,List<double[]> centers){
    int[] y=new int[samples.size()];
    for(int i=0;i<y.length;i++){
      double[] z=MathUtils._zscore(samples.get(i));double best=-Double.MAX_VALUE;int index=-1;
      for(int j=0;j<centers.size();j++){
        double score=Arrays.stream(MathUtils._ncc(z,centers.get(j))).max().orElseThrow();
        if(!Double.isFinite(score))throw new IllegalStateException("nonfinite assignment");
        if(score>best){best=score;index=j;}
      }if(index<0)throw new IllegalStateException("unassigned sample");y[i]=index;
    }return y;
  }
  static List<double[]> raw(Session s,JsonObject r)throws Exception{
    int l=n(r,"l");List<double[]> rows=new ArrayList<>();double[] a=new double[l];int pos=0;
    long expected=r.get("a").getAsLong();
    try(SessionDataSet rs=s.executeQueryStatement("select s0 from "+DEVICE+" where time>="+expected+" and time<="+r.get("b"))){
      r.addProperty("engine_query_id",queryId(rs));
      while(rs.hasNext()){
        org.apache.iotdb.tsfile.read.common.RowRecord record=rs.next();
        if(record.getTimestamp()!=expected++)throw new IOException("noncontiguous raw input");
        double x=Double.parseDouble(record.getFields().get(0).getStringValue());if(!Double.isFinite(x))throw new IOException("nonfinite raw input");
        a[pos++]=x;if(pos==l){rows.add(a);a=new double[l];pos=0;}
      }
    }if(expected!=r.get("b").getAsLong()+1||pos!=0)throw new IOException("raw count");return rows;
  }
  static long configureQueryTimeout(Session s,JsonObject r){
    double seconds=r.has("timeout")?r.get("timeout").getAsDouble():3600.0;
    if(!Double.isFinite(seconds)||seconds<=0||seconds>Long.MAX_VALUE/1000.0)throw new IllegalArgumentException("invalid query timeout");
    long millis=Math.max(1L,(long)Math.ceil(seconds*1000.0));
    s.setQueryTimeout(millis);
    return millis;
  }
  static void query(Session s,JsonObject r)throws Exception{
    long timeoutMs=configureQueryTimeout(s,r);
    try{queryWithinBudget(s,r);}
    catch(org.apache.iotdb.rpc.StatementExecutionException e){
      if(e.getStatusCode()==701){
        System.err.println("@@IOTDB_QUERY_TIMEOUT@@ budget_ms="+timeoutMs);
        System.err.flush();
      }
      throw e;
    }
  }
  static void queryWithinBudget(Session s,JsonObject r)throws Exception{
    Path out=Paths.get(t(r,"out"));Files.createDirectories(out);
    String method=t(r,"method");List<double[]> centers=null, fetched=null;int[] y=null;double assignSeconds=0;
    JsonObject result=new JsonObject();long start;double algorithmSeconds=0;
    if(method.equals("fetch")||Arrays.asList("FrOKShape","WFCM","PAM-DTW").contains(method)){
      start=System.nanoTime();fetched=raw(s,r);
      long algorithmStart=System.nanoTime();
      if(method.equals("FrOKShape"))y=new org.FrOKShape(fetched,n(r,"l"),n(r,"k"),0.6).fit();
      if(method.equals("WFCM"))y=new org.wFCM(fetched,n(r,"l"),n(r,"k")).fit();
      if(method.equals("PAM-DTW"))y=new org.PAM(fetched,n(r,"l"),n(r,"k")).fit();
      if(!method.equals("fetch"))algorithmSeconds=(System.nanoTime()-algorithmStart)/1e9;
    }else{
      String call;
      if(method.equals("Raw-K"))call="kshapeudf(s0,'k'='"+n(r,"k")+"','l'='"+n(r,"l")+"')";
      else if(method.equals("Raw-M"))call="kshapemudf(s0,'k'='"+n(r,"k")+"','l'='"+n(r,"l")+"','r'='0.2','edK'='"+(n(r,"k")+2)+"')";
      else call=(method.endsWith("K")?"lsmkshape":"lsmmshape")+"(s0,'level'='"+(method.startsWith("Chunk")?"chunk":"page")+"','theta_page'='"+r.get("theta_page")+"','theta_chunk'='"+r.get("theta_chunk")+"')";
      String sql="select "+call+" from "+DEVICE+" where time>="+r.get("a")+" and time<="+r.get("b");
      Files.writeString(out.resolve("query.sql"),sql+"\n");
      List<Double> values=new ArrayList<>();start=System.nanoTime();
      try(SessionDataSet rs=s.executeQueryStatement(sql)){
        r.addProperty("engine_query_id",queryId(rs));
        while(rs.hasNext())for(Field f:rs.next().getFields())if(f.getDataType()!=null){
          double x=Double.parseDouble(f.getStringValue());if(!Double.isFinite(x))throw new IOException("nonfinite center");values.add(x);
        }
      }
      if(values.size()!=n(r,"k")*n(r,"l"))throw new IOException("incomplete centers: "+values.size());
      centers=new ArrayList<>();for(int i=0;i<n(r,"k");i++){double[] a=new double[n(r,"l")];for(int j=0;j<a.length;j++)a[j]=values.get(i*a.length+j);centers.add(a);}
    }
    result.addProperty("query_seconds",(System.nanoTime()-start)/1e9);
    result.addProperty("engine_query_id",r.get("engine_query_id").getAsLong());
    if(algorithmSeconds>0)result.addProperty("algorithm_seconds",algorithmSeconds);
    if(centers!=null){
      matrix(out.resolve("centers.tsv"),centers);
      if(r.has("samples")&&!r.get("samples").isJsonNull()){
        long a=System.nanoTime();y=assign(readMatrix(t(r,"samples"),n(r,"l")),centers);assignSeconds=(System.nanoTime()-a)/1e9;
      }
    }
    if(method.equals("fetch"))matrix(out.resolve("fetched.tsv"),fetched);
    if(y!=null){if(y.length!=(r.get("b").getAsLong()-r.get("a").getAsLong()+1)/n(r,"l"))throw new IOException("label count");labels(out.resolve("labels.csv"),y);}
    result.addProperty("assignment_seconds",assignSeconds);
    Files.writeString(out.resolve("result.json"),G.toJson(result));
    System.out.println("completed "+method+" "+out);System.out.flush();
  }
  static void importProgress(long persisted,long sent,long total,int file,int files,int batch,int batches,String stage,boolean completed){
    String status="已刷盘 "+persisted+"/"+total+" 点；已发送 "+sent+" 点；文件 "+file+"/"+files;
    if(stage.startsWith("flush"))status+="；正在刷盘和构建元数据（批次 "+batch+"/"+batches+"）";
    else if(stage.equals("verify"))status+="；核验总点数和时间范围";
    else status+="；读取并写入数据";
    JsonObject event=new JsonObject();event.addProperty("activity","IoTDB 数据导入（按已刷盘点数）");
    event.addProperty("current",persisted);event.addProperty("total",total);event.addProperty("status",status);
    event.addProperty("completed",completed);event.addProperty("stage",stage);
    System.out.println("EXPERIMENT_PROGRESS:"+G.toJson(event));System.out.flush();
  }
  static void insert(Session s,JsonObject r)throws Exception{
    s.setStorageGroup("root.experiment");
    s.createTimeseries(DEVICE+".s0",TSDataType.DOUBLE,TSEncoding.PLAIN,CompressionType.SNAPPY);
    s.executeNonQueryStatement("CREATE FUNCTION kshapeudf AS 'org.apache.iotdb.library.dmatch.UDTFKShape'");
    s.executeNonQueryStatement("CREATE FUNCTION kshapemudf AS 'org.apache.iotdb.library.dmatch.UDTFKShapeM'");
    long count=0,sent=0,persisted=0,total=r.get("points").getAsLong();int fileNumber=0;
    boolean loading=r.has("load_files");int totalFiles=r.getAsJsonArray(loading?"load_files":"input_files").size();
    int flushPoints=n(r,"page_points")*n(r,"g");int batches=(int)((total+flushPoints-1)/flushPoints);
    Tablet tab=new Tablet(DEVICE,Collections.singletonList(new MeasurementSchema("s0",TSDataType.DOUBLE)),2048);
    if(loading){
      progress("IoTDB 加载 TsFile",0,totalFiles,"正在打开待加载文件",false,true);
      for(JsonElement f:r.getAsJsonArray("load_files")){
        progress("IoTDB 加载 TsFile",fileNumber,totalFiles,"正在加载第 "+(fileNumber+1)+"/"+totalFiles+" 个文件",false,true);
        s.executeNonQueryStatement("load '"+f.getAsString().replace("\\","/").replace("'","''")+"' autoregister=true");
        fileNumber++;progress("IoTDB 加载 TsFile",fileNumber,totalFiles,"已加载文件 "+fileNumber+"/"+totalFiles,false,true);
      }
    }else{
      importProgress(0,0,total,0,totalFiles,0,batches,"sending",false);
      for(JsonElement file:r.getAsJsonArray("input_files")){
        fileNumber++;boolean firstLine=true;
        try(BufferedReader br=Files.newBufferedReader(Paths.get(file.getAsString()))){for(String line;(line=br.readLine())!=null;){
          String[] v=line.split(",");long ts;
          try{ts=Long.parseLong(v[0]);}catch(NumberFormatException e){if(firstLine){firstLine=false;continue;}throw e;}
          firstLine=false;
          if(ts>=total)break;double x=Double.parseDouble(v[1]);if(!Double.isFinite(x))throw new IOException("nonfinite input");
          int i=tab.rowSize++;tab.addTimestamp(i,ts);tab.addValue("s0",i,x);count++;
          boolean flush=count%flushPoints==0;
          if(tab.rowSize==2048||flush){
            s.insertTablet(tab);tab.reset();sent=count;
            long now=System.nanoTime();
            if(now-progressAt>=500000000L||sent==2048||sent==total){progressAt=now;importProgress(persisted,sent,total,fileNumber,totalFiles,0,batches,"sending",false);}
          }
          if(flush){
            int batch=(int)(count/flushPoints);
            importProgress(persisted,sent,total,fileNumber,totalFiles,batch,batches,"flush_"+batch,false);
            s.executeNonQueryStatement("flush");persisted=sent;
            importProgress(persisted,sent,total,fileNumber,totalFiles,batch,batches,"sending",false);
          }
        }}
      }
    }
    if(tab.rowSize>0){s.insertTablet(tab);sent=count;}
    if(!loading)importProgress(persisted,sent,total,fileNumber,totalFiles,batches,batches,"flush_"+batches,false);
    s.executeNonQueryStatement("flush");persisted=sent;
    if(!loading)importProgress(persisted,sent,total,fileNumber,totalFiles,batches,batches,"verify",false);
    else progress("IoTDB 加载 TsFile",totalFiles,totalFiles,"文件已加载，正在核验总点数",false,true);
    try(SessionDataSet rs=s.executeQueryStatement("select count(s0),min_time(s0),max_time(s0) from "+DEVICE)){
      List<Field> f=rs.next().getFields();
      if(Long.parseLong(f.get(0).getStringValue())!=total||Long.parseLong(f.get(1).getStringValue())!=0||Long.parseLong(f.get(2).getStringValue())!=total-1)throw new IOException("import count/range");
    }
    if(!loading)importProgress(total,total,total,totalFiles,totalFiles,batches,batches,"verify",true);
    else progress("IoTDB 加载 TsFile",totalFiles,totalFiles,"导入与核验完成",true,true);
  }
  static void layout(JsonObject r)throws Exception{
    org.apache.iotdb.tsfile.common.conf.TSFileConfig c=TSFileDescriptor.getInstance().getConfig();
    c.setClusterNum(n(r,"k"));c.setSeqLength(n(r,"l"));c.setMaxNumberOfPointsInPage(n(r,"page_points"));c.setPageSizeInByte(1073741824);
    MeasurementSchema schema=new MeasurementSchema("s0",TSDataType.DOUBLE,TSEncoding.PLAIN,CompressionType.SNAPPY);
    int finished=0,totalFiles=r.getAsJsonArray("chunks").size();
    long finishedPages=0,totalPages=0;
    for(JsonElement item:r.getAsJsonArray("chunks"))totalPages+=item.getAsJsonObject().getAsJsonArray("pages").size();
    progress("IoTDB 构建 TsFile",0,totalFiles,"正在构建 Page/Chunk 元数据",false,true);
    for(JsonElement item:r.getAsJsonArray("chunks")){
      JsonObject ch=item.getAsJsonObject();Path file=Paths.get(t(ch,"file"));Files.createDirectories(file.getParent());
      try(TsFileIOWriter w=new TsFileIOWriter(file.toFile())){
        w.startChunkGroup(DEVICE);ChunkWriterImpl chunk=new ChunkWriterImpl(schema);
        long previous=-1;
        for(JsonElement p:ch.getAsJsonArray("pages")){
          int count=0;
          try(BufferedReader br=Files.newBufferedReader(Paths.get(p.getAsString()))){for(String line;(line=br.readLine())!=null;){
            String[] v=line.split(",");long ts;try{ts=Long.parseLong(v[0]);}catch(NumberFormatException e){if(count==0)continue;throw e;}
            if(ts<=previous)throw new IOException("overlapping pages cannot share a chunk");previous=ts;
            double x=Double.parseDouble(v[1]);if(!Double.isFinite(x))throw new IOException("nonfinite input");chunk.write(ts,x);count++;
          }}if(count==0||count>n(r,"page_points"))throw new IOException("invalid page size");chunk.sealCurrentPage();
          finishedPages++;progress("IoTDB 构建 TsFile",finished,totalFiles,"已封页 "+finishedPages+"/"+totalPages+"；文件 "+(finished+1)+"/"+totalFiles,false,false);
        }
        chunk.writeToFileWriter(w);w.endChunkGroup();w.endFile();
        finished++;progress("IoTDB 构建 TsFile",finished,totalFiles,"已完成 "+finished+"/"+totalFiles+" 个文件；Page "+finishedPages+"/"+totalPages,false,finished==totalFiles);
      }
    }
    progress("IoTDB 构建 TsFile",totalFiles,totalFiles,"TsFile 构建完成",true,true);
  }
  public static void main(String[] args)throws Exception{
    JsonObject request=JsonParser.parseString(Files.readString(Paths.get(args[3]))).getAsJsonObject();String action=args[0];
    if(action.equals("layout")){layout(request);return;}
    Session s=new Session(args[1],Integer.parseInt(args[2]),"root","root");try{
      s.open();
      if(action.equals("ping")){try(SessionDataSet rs=s.executeQueryStatement("show version")){while(rs.hasNext())rs.next();}}
      else if(action.equals("import"))insert(s,request);
      else if(action.equals("query"))for(JsonElement r:request.getAsJsonArray("jobs"))query(s,r.getAsJsonObject());
      else if(action.equals("serve")){
        System.out.println("@@READY");System.out.flush();
        BufferedReader in=new BufferedReader(new InputStreamReader(System.in,java.nio.charset.StandardCharsets.UTF_8));
        for(String line;(line=in.readLine())!=null;){
          if(line.equals("QUIT"))break;
          query(s,JsonParser.parseString(line).getAsJsonObject());
          System.out.println("@@DONE");System.out.flush();
        }
      }
      else throw new IllegalArgumentException(action);
    }finally{s.close();}
  }
}
