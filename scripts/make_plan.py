from runtime import *

def formal_repeats(cfg,section):
    count=cfg.get('formal_per_point_by_section',{}).get(section,cfg['formal_per_point'])
    if type(count) is not int or count<1:raise ValueError('Invalid formal repeat count for '+section)
    return count

def query_budget(cfg,section):
    value=cfg.get('query_timeout_seconds_by_section',{}).get(section,cfg['query_timeout_seconds'])
    if not isinstance(value,(int,float)) or isinstance(value,bool) or value<=0:raise ValueError('Invalid query budget for '+section)
    return value
