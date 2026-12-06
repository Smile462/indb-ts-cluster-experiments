"""Deterministic physical Page -> Chunk assignment and independent interval checks."""
from collections import Counter, defaultdict

def assign(pages, group_size=8):
    ordered=sorted(pages,key=lambda p:(int(p['start_time']),int(p['end_time'])))
    lanes=[]
    for p in ordered:
        lane=next((lane for lane in lanes if int(lane[-1]['end_time'])<int(p['start_time'])),None)
        if lane is None:lane=[];lanes.append(lane)
        lane.append(p)
    groups=[]
    for lane_index,lane in enumerate(lanes):
        for i in range(0,len(lane),group_size):
            group=lane[i:i+group_size];chunk_id=len(groups)
            for position,p in enumerate(group):
                p.update(chunk_id=chunk_id,page_in_chunk=position,ordered_lane=lane_index)
            groups.append(group)
    return groups

def analyze(pages,length,group_size=8):
    pages=sorted(pages,key=lambda p:int(p['start_time']));overlap=set();complement=set();hist=Counter()
    inner=cross=0;right=0;union=0;physical=0
    for i,p in enumerate(pages):
        a=int(p['start_time']);b=int(p['end_time'])+1;count=int(p['physical_rows'])
        if not 0<=a<b or count!=b-a or a>right:raise ValueError('Invalid Page interval, count or union gap')
        if i and (a<=int(pages[i-1]['start_time']) or b<=int(pages[i-1]['end_time'])+1):raise ValueError('Page intervals must be proper, increasing intervals')
        union+=max(0,b-right);right=max(right,b);physical+=count
        if i:
            previous=pages[i-1];end=int(previous['end_time'])+1;intersection=max(0,end-a)
            if intersection:
                overlap.update([i-1,i]);hist[intersection]+=1
            elif a==end and a%length:
                complement.update([i-1,i])
                if int(previous['chunk_id'])==int(p['chunk_id']):inner+=1
                else:cross+=1
    groups=defaultdict(list)
    for p in pages:groups[int(p['chunk_id'])].append(p)
    spans=[];g_hist=Counter();full=tails=0
    for cid,group in sorted(groups.items()):
        group.sort(key=lambda p:int(p['page_in_chunk']))
        if [int(p['page_in_chunk']) for p in group]!=list(range(len(group))):raise ValueError('Invalid Page position in Chunk')
        if not 1<=len(group)<=group_size:raise ValueError('Invalid Chunk Page count')
        if len(group)<group_size:
            tails+=1
            lane=int(group[0]['ordered_lane'])
            if any(int(p['ordered_lane'])==lane and int(p['start_time'])>int(group[-1]['start_time']) for p in pages):raise ValueError('Only ordered-lane tail Chunks may be short')
        else:full+=1
        for a,b in zip(group,group[1:]):
            if int(a['end_time'])>=int(b['start_time']):raise ValueError('Time overlap inside one Chunk')
        g_hist[len(group)]+=1
        spans.append((int(group[0]['start_time']),int(group[-1]['end_time']),cid))
    # Chunk span overlap is reported separately from Page overlap; it is not the
    # experiment's Page-ratio axis and can include holes inside a sparse Chunk.
    participants=set();pairs=0;lengths=[];active=[]
    for a,b,cid in sorted(spans):
        active=[x for x in active if x[1]>=a]
        for pa,pb,pcid in active:
            participants.update([cid,pcid]);pairs+=1;lengths.append(min(b,pb)-a+1)
        active.append((a,b,cid))
    n=len(pages)
    return {'total_physical_pages':n,'total_chunks':len(groups),'pages_per_chunk_histogram':dict(g_hist),
        'full_chunks':full,'tail_chunks':tails,'ordered_lanes':len({int(p['ordered_lane']) for p in pages}),
        'union_points':union,'union_end_exclusive':right,'physical_points_including_duplicates':physical,
        'duplicate_rows':physical-union,'complementary_page_count':len(complement),'overlap_page_count':len(overlap),
        'designed_complementary_ratio':len(complement)/n,'designed_overlapped_ratio':len(overlap)/n,
        'complementary_boundaries_inside_chunk':inner,'complementary_boundaries_across_chunks':cross,
        'adjacent_overlap_histogram':dict(hist),'chunk_span_overlap_participants':len(participants),
        'chunk_span_overlap_ratio':len(participants)/len(groups),'chunk_span_overlap_pairs':pairs,
        'chunk_span_overlap_length_min':min(lengths,default=0),'chunk_span_overlap_length_max':max(lengths,default=0)}
