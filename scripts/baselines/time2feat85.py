"""Time2Feat author implementation adapter; input contains no true labels."""
import os
os.environ.update(OMP_NUM_THREADS='1',OPENBLAS_NUM_THREADS='1',MKL_NUM_THREADS='1',NUMEXPR_NUM_THREADS='1')
import sys
from pathlib import Path
import time
import random
import json
import numpy as np
sys.path.insert(0,str(Path(__file__).resolve().parent/'adapted/time2feat'))
from t2f.extraction.extractor import feature_extraction
from t2f.utils.importance_old import feature_selection
from t2f.model.clustering import ClusterWrapper

def main():
    source,k,seed,out=sys.argv[1:];k=int(k);seed=int(seed);out=Path(out);out.mkdir(parents=True,exist_ok=True)
    random.seed(seed);np.random.seed(seed)
    start=time.perf_counter();x=np.loadtxt(source,delimiter='\t',ndmin=2)
    if not np.isfinite(x).all():raise ValueError('Nonfinite input')
    feats=feature_extraction(x[:,:,None],batch_size=100,p=1)
    selected=feature_selection(feats,labels={},context={'model_type':'KMeans','transform_type':'std'})
    if not selected:raise ValueError('No valid features')
    y=ClusterWrapper(n_clusters=k,model_type='KMeans',transform_type='std').fit_predict(feats[selected])
    elapsed=time.perf_counter()-start
    if len(y)!=len(x) or not np.isfinite(y).all():raise ValueError('Invalid predictions')
    np.savetxt(out/'labels.csv',y,fmt='%d')
    (out/'result.json').write_text(json.dumps({'query_seconds':elapsed,'assignment_seconds':0.0,'n':len(x),'k':k,'seed':seed,'features_extracted':len(feats.columns),'features_selected':len(selected)}),encoding='utf-8')

if __name__=='__main__':main()
