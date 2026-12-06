"""Keep the Python baseline interpreter alive across the paired calls."""
import json,sys
import time2feat85
def main():
    print('@@READY',flush=True)
    for line in sys.stdin:
        if line.strip()=='QUIT':break
        r=json.loads(line)
        sys.argv=['time2feat85.py',r['source'],str(r['k']),str(r['seed']),r['out']]
        time2feat85.main()
        print('@@DONE',flush=True)

if __name__=='__main__':
    import multiprocessing
    multiprocessing.freeze_support()
    main()
