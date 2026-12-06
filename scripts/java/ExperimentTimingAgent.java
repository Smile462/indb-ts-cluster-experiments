package experiment.timing;

import java.lang.instrument.*;
import java.security.ProtectionDomain;
import javassist.*;

/** Timing-only instrumentation of the published server; no algorithm changes. */
public final class ExperimentTimingAgent implements ClassFileTransformer {
  public static void premain(String args, Instrumentation instrumentation) {
    instrumentation.addTransformer(new ExperimentTimingAgent());
  }
  public byte[] transform(ClassLoader loader,String name,Class<?> type,ProtectionDomain domain,byte[] bytes) {
    String root="org/apache/iotdb/db/service/thrift/impl/TSServiceImpl";
    if(!name.equals(root)&&!name.equals(root+"$FetchResultsTask"))return null;
    try {
      ClassPool pool=new ClassPool(true);pool.appendClassPath(new LoaderClassPath(loader));
      CtClass target=pool.makeClass(new java.io.ByteArrayInputStream(bytes));
      if(name.equals(root)) {
        CtMethod m=target.getDeclaredMethod("executeQueryPlan");
        m.addLocalVariable("experimentStarted",CtClass.longType);
        m.insertBefore("{experiment.timing.ExperimentTimingProbe.register($2.getQueryId(),$2.getStatement());experimentStarted=System.nanoTime();}");
        m.insertAfter("{long elapsed=System.nanoTime()-experimentStarted;experiment.timing.ExperimentTimingProbe.segment($2.getQueryId(),\"initial\",elapsed);}");
      }else {
        for(CtMethod m:target.getDeclaredMethods("call")) {
          if(m.getReturnType().getName().equals("java.lang.Object"))continue;
          m.addLocalVariable("experimentStarted",CtClass.longType);
          m.insertBefore("{experimentStarted=System.nanoTime();}");
          m.insertAfter("{long elapsed=System.nanoTime()-experimentStarted;experiment.timing.ExperimentTimingProbe.segment(this.queryId,\"fetch\",elapsed);}");
        }
      }
      byte[] transformed=target.toBytecode();target.detach();
      System.out.println("EXPERIMENT_TIMING_READY:"+name);return transformed;
    }catch(Exception error){
      error.printStackTrace();return null; // Missing observations fail the runner, never substitute client time.
    }
  }
}
