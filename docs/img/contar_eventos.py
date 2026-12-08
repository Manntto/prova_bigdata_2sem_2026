import json,sys,csv,collections
c=collections.Counter()
for l in open(sys.argv[1],encoding="utf-8"):
    if l.strip(): c[json.loads(l)["event_type"]]+=1
w=csv.writer(open(sys.argv[2],"w",newline=""),lineterminator="\n"); w.writerow(["event_type","count"])
for k in sorted(c): w.writerow([k,c[k]])
