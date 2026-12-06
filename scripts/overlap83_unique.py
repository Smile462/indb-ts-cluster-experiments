"""Range-overlapping Pages partition one canonical timestamp/value stream."""
from array import array
from decimal import Decimal
from collections import Counter
from section83_layout import assign, analyze

SCHEMA='section83-unique-overlap-v2'
CAP=10240

def participating_count(n,ratio):
    target=Decimal(str(ratio))*n
    return min([0,*range(2,n+1)],key=lambda m:(abs(Decimal(m)-target),m))

def construct(total,ratio,overlap):
    sizes=[min(CAP,total-a) for a in range(0,total,CAP)]
    n=len(sizes);m=participating_count(n,ratio);start=(n-m)//2
    groups=[[i] for i in range(start)] if m else [[i] for i in range(n)]
    if m:
        cursor=start
        if m%2:groups.append(list(range(cursor,cursor+3)));cursor+=3
        while cursor<start+m:groups.append([cursor,cursor+1]);cursor+=2
        groups.extend([i] for i in range(start+m,n))
    pages=[array('I') for _ in sizes]
    bounds=[0]
    for size in sizes:bounds.append(bounds[-1]+size)
    for group in groups:
        if len(group)==1:
            i=group[0];pages[i].extend(range(bounds[i],bounds[i+1]));continue
        regions=[]
        for i,j in zip(group,group[1:]):
            # Preserve both actual endpoint observations even for a short tail.
            right=min(overlap//2,sizes[j]-1);left=overlap-right
            if not 0<left<sizes[i] or not 0<right<sizes[j]:
                raise ValueError('Requested overlap is infeasible for these Page sizes')
            regions.append((bounds[j]-left,bounds[j]+right,i,j,left))
        cursor=bounds[group[0]]
        for a,b,i,j,left in regions:
            if a<cursor:raise ValueError('Adjacent redistribution regions intersect')
            pages[i].extend(range(cursor,a))
            for position,timestamp in enumerate(range(a,b)):
                owner=i if (position+1)*left//overlap>position*left//overlap else j
                pages[owner].append(timestamp)
            cursor=b
        pages[group[-1]].extend(range(cursor,bounds[group[-1]+1]))
    for i,timestamps in enumerate(pages):
        if len(timestamps)!=sizes[i]:raise AssertionError('Page row count changed')
        if any(a>=b for a,b in zip(timestamps,timestamps[1:])):raise AssertionError('Unsorted Page')
    return pages,m

def geometry(pages,length):
    # The legacy interval auditor checks Chunk/lane geometry. Its dense row
    # assumption is used only on copies; real Page cardinalities remain separate.
    dense=[{**p,'physical_rows':int(p['end_time'])-int(p['start_time'])+1} for p in pages]
    result=analyze(dense,length,8)
    total=sum(int(p['physical_rows']) for p in pages)
    if total!=result['union_points']:raise ValueError('Canonical union size changed')
    result.update(physical_points_including_duplicates=total,duplicate_rows=0,
        timestamp_semantics='unique timestamps; intersecting Page ranges',
        page_rows_min=min(int(p['physical_rows']) for p in pages),
        page_rows_max=max(int(p['physical_rows']) for p in pages),
        page_range_span_min=min(int(p['end_time'])-int(p['start_time'])+1 for p in pages),
        page_range_span_max=max(int(p['end_time'])-int(p['start_time'])+1 for p in pages),
        sparse_page_count=sum(int(p['physical_rows'])<int(p['end_time'])-int(p['start_time'])+1 for p in pages))
    return result

def check_geometry(pages,length,total,target,overlap):
    stats=geometry(pages,length);n=len(pages);m=participating_count(n,target)
    if stats['overlap_page_count']!=m:raise ValueError('Wrong actual overlap participation')
    if stats['union_end_exclusive']!=total:raise ValueError('Wrong range coverage')
    if stats['adjacent_overlap_histogram']!=({overlap:m//2+(1 if m%2 else 0)} if m else {}):
        # A triple contributes two edges; (m-3)/2+2 == (m+1)/2.
        raise ValueError('Wrong range intersection lengths')
    sizes=sorted(int(p['physical_rows']) for p in pages)
    expected=sorted([CAP]*(total//CAP)+([total%CAP] if total%CAP else []))
    if sizes!=expected:raise ValueError('Every Page must have 10240 rows except the single source tail')
    return stats

def verify_files(pages,source,actual_path=lambda p:p['file']):
    seen=bytearray(len(source));full=0
    for p in pages:
        count=0;first=None;last=-1
        with open(actual_path(p),'rb') as stream:
            header=next(stream)
            if not header.startswith(b'Time,'):raise ValueError('Missing Page CSV header')
            for raw in stream:
                timestamp=int(raw.partition(b',')[0])
                if timestamp<=last or not 0<=timestamp<len(source):raise ValueError('Bad timestamp order/domain')
                if seen[timestamp]:raise ValueError('Repeated timestamp across Pages')
                if raw!=source[timestamp]:raise ValueError('Canonical value/timestamp changed')
                seen[timestamp]=1;count+=1;full+=1
                if first is None:first=timestamp
                last=timestamp
        if (first,last,count)!=(int(p['start_time']),int(p['end_time']),int(p['physical_rows'])):
            raise ValueError('Page payload differs from manifest')
    if full!=len(source) or not all(seen):raise ValueError('Missing canonical observations')
    return {'unique_timestamps':full,'duplicate_timestamps':0,'missing_timestamps':0,
            'canonical_values_preserved':True,'actual_rows_and_ranges_verified':True}
