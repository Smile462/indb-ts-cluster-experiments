package experiment.timing;

import java.util.concurrent.ConcurrentHashMap;

public final class ExperimentTimingProbe {
  private static final ConcurrentHashMap<Long,Boolean> observed=new ConcurrentHashMap<>();
  public static void register(long queryId,String sql) {
    if(sql!=null&&sql.contains("root.experiment."))observed.put(queryId,true);
  }
  public static void segment(long queryId,String phase,long nanos) {
    if(!observed.containsKey(queryId))return;
    // Observation emission occurs after the timed region.
    System.out.println("EXPERIMENT_ENGINE:{\"query_id\":"+queryId+",\"phase\":\""+phase+"\",\"nanoseconds\":"+nanos+"}");
  }
}
