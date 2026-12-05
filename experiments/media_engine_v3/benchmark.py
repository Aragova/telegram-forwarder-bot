"""Stage 3: controlled synthetic comparison, no production secrets or Telegram."""
import asyncio, concurrent.futures, json, os, re, signal, statistics, subprocess, sys, threading, time
from pathlib import Path
from fractions import Fraction
from experiments.media_engine_v2.benchmark import cg_value

CASES={
    "hd":(1280,720,1280,720,8,False),
    "vertical-audio":(720,1280,640,360,8,True),
    "fhd-audio":(1920,1080,640,360,25,True),
    "parallel":(1280,720,1280,720,8,False),
    "stress":(1280,720,1280,720,8,False),
    "sanitizers":(320,180,320,180,3,True),
}
def call(args, timeout=300):
    proc=subprocess.run([str(x) for x in args],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,timeout=timeout)
    if proc.returncode:
        raise RuntimeError(f"exit={proc.returncode} command={args[0]} stderr tail:\n{proc.stderr[-12000:]}")
    return proc
def ff(*args): return call(["ffmpeg","-hide_banner","-nostdin","-loglevel","error","-y",*args])
def probe(p): return json.loads(call(["ffprobe","-v","error","-show_streams","-show_format","-of","json",p]).stdout)
def fixture(w,h,iw,ih,duration,audio):
    args=["-f","lavfi","-i",f"testsrc2=size={w}x{h}:rate=30:duration={duration+3}"]
    if audio: args+=["-f","lavfi","-i",f"sine=frequency=997:sample_rate=48000:duration={duration+3}","-c:a","pcm_s16le","-ac","2"]
    else: args+=["-an"]
    ff(*args,"-c:v","libx264","-preset","veryfast","-crf","20","-g","30","-threads","2","-pix_fmt","yuv420p","source.mkv")
    ff("-f","lavfi","-i",f"testsrc2=size={iw}x{ih}:rate=30:duration=2","-vf","hue=h=80","-c:v","libx264","-preset","veryfast","-g","30","-threads","2","-pix_fmt","yuv420p","intro.mp4")
def dims(w,h):
    return (720,1280) if h>w else (1280,720) if w>=1920 or h>=1080 else (w,h)
def graph(w,h,d,audio):
    f=f",scale={w}:{h}:force_original_aspect_ratio=decrease,pad={w}:{h}:(ow-iw)/2:(oh-ih)/2,setsar=1,format=yuv420p"
    g=f"[0:v]setpts=N/(30*TB),trim=end_frame=60,setpts=N/(30*TB){f}[i];[1:v]setpts=N/(30*TB),trim=start_frame=30:end_frame={(d+1)*30},setpts=N/(30*TB){f}[m];[i][m]concat=n=2:v=1:a=0[v]"
    if audio:
        g+=f";[1:a]aresample=48000,aformat=sample_fmts=fltp:sample_rates=48000:channel_layouts=stereo,atrim=start_sample=48000:end_sample={(d+1)*48000},asetpts=N/SR/TB,adelay=2000:all=1,apad,atrim=end_sample={(d+2)*48000},asetpts=N/SR/TB[a]"
    return g
def cli(out,w,h,d,audio,t,crf,reference=False):
    a=["-threads",t,"-i","intro.mp4","-threads",t,"-i","source.mkv","-filter_complex_threads",t,"-filter_complex",graph(w,h,d,audio and not reference),"-map","[v]"]
    if audio and not reference: a+=["-map","[a]","-c:a","aac","-b:a","96k","-ar","48000","-ac","2"]
    else:a+=["-an"]
    if reference:a+=["-c:v","ffv1","-threads",t]
    else:a+=["-c:v","libx264","-preset","veryfast","-crf",crf,"-threads",t,"-r","30","-fps_mode","cfr","-movflags","+faststart"]
    ff(*a,out)
async def current(out,w,h,d,audio,cache=False):
    from app.video_processor import VideoProcessor
    p=VideoProcessor(bot=object());p.min_free_space_gb=0
    info=await p.get_video_info("source.mkv",use_cache=False)
    profile=p._get_processing_profile(info)
    assert (profile["target_width"],profile["target_height"])==(w,h)
    cut=out+".cut.mp4"
    assert await p.cut_video_accurate("source.mkv",cut,1,d,info,profile)
    intro="cached-intro.mp4" if cache else await p.create_intro_matching_video("intro.mp4",profile,2)
    assert intro and await p.concat_videos_safe(intro,cut,out,profile,audio,expected_duration=d+2)
    Path(cut).unlink()
    if not cache:Path(intro).unlink()
def pyav_video(out,w,h,d,t,crf):
    import av
    with av.open(out,"w",options={"movflags":"+faststart"}) as dest:
        st=dest.add_stream("libx264",rate=30)
        st.width=w;st.height=h;st.pix_fmt="yuv420p";st.thread_count=t
        st.options={"preset":"veryfast","crf":str(crf)}
        count=0
        for path,lo,hi in [("intro.mp4",0,60),("source.mkv",30,(d+1)*30)]:
            with av.open(path) as src:
                src.streams.video[0].codec_context.thread_count=t
                for index,frame in enumerate(src.decode(video=0)):
                    if index>=hi:break
                    if index<lo:continue
                    assert (frame.width,frame.height)==(w,h)
                    frame=frame.reformat(format="yuv420p")
                    frame.pts=count;frame.time_base=Fraction(1,30)
                    frame.pict_type=0
                    for pkt in st.encode(frame):dest.mux(pkt)
                    count+=1
        assert count==(d+2)*30,count
        for pkt in st.encode():dest.mux(pkt)
def render(mode,out,w,h,d,audio,t,crf):
    if mode in ("current","cached"):asyncio.run(current(out,w,h,d,audio,mode=="cached"))
    elif mode=="cli":cli(out,w,h,d,audio,t,crf)
    elif mode=="pyav":pyav_video(out,w,h,d,t,crf)
    elif mode=="native":call(["./native","intro.mp4","source.mkv",out,1,d,w,h,t,crf,int(audio)])
    else:raise ValueError(mode)
def validate(out,w,h,d,audio):
    data=probe(out);v=next(s for s in data["streams"] if s["codec_type"]=="video")
    assert (v["width"],v["height"],v["pix_fmt"])==(w,h,"yuv420p"),v
    assert Fraction(v["avg_frame_rate"])==30 and int(v["nb_frames"])==(d+2)*30,v
    assert abs(float(v["duration"])-(d+2))<0.05,v
    aud=[s for s in data["streams"] if s["codec_type"]=="audio"]
    assert bool(aud)==audio,aud
    info={"bytes":Path(out).stat().st_size,"frames":int(v["nb_frames"]),"video_duration":float(v["duration"])}
    if audio:
        a=aud[0];assert abs(float(a["duration"])-float(v["duration"]))<0.12,a
        # Decode to raw PCM; inspect 20 ms RMS windows instead of truncated stderr.
        import array, math
        pcm=subprocess.check_output(["ffmpeg","-v","error","-i",out,"-vn","-ac","1","-ar","48000","-f","s16le","-"],timeout=60)
        samples=array.array("h");samples.frombytes(pcm)
        rms=[math.sqrt(sum(x*x for x in samples[i:i+960])/960) for i in range(0,len(samples)-959,960)]
        starts=[i*.02 for i in range(len(rms)-2) if min(rms[i:i+3])>200]
        assert starts,"no audible signal"
        onset=starts[0];assert abs(onset-2)<0.10,f"audio onset {onset:.3f}s expected 2s"
        assert statistics.median(rms[150:200])>200,"audio missing after intro"
        info.update(audio_onset_s=onset,audio_duration=float(a["duration"]))
    ff("-xerror","-i",out,"-f","null","-")
    return info
def quality(out):
    def metric(name,pattern):
        g=f"[0:v]settb=1/30,setpts=N[r];[1:v]settb=1/30,setpts=N[t];[r][t]{name}=shortest=1"
        result=call(["ffmpeg","-hide_banner","-nostdin","-i","ref.mkv","-i",out,"-filter_complex_threads","2","-lavfi",g,"-f","null","-"])
        match=re.search(pattern,result.stderr)
        assert match,result.stderr[-2000:]
        return float(match.group(1))
    r={"ssim":metric("ssim",r"All:([0-9.]+)"),"psnr_db":metric("psnr",r"average:([0-9.]+|inf)")}
    return r
def measure(commands,cg):
    samples=[];jitter=[];stop=threading.Event()
    def sample():
        while not stop.is_set():
            samples.append((cg_value(cg,"memory.current"),cg_value(cg,"memory.stat","anon")))
            stop.wait(.05)
    def heartbeat():
        # Synthetic scheduler latency, not live bot/UI.
        previous=time.monotonic()
        while not stop.wait(.02):
            now=time.monotonic();jitter.append(max(0,(now-previous-.02)*1000));previous=now
    workers=[threading.Thread(target=f,daemon=True) for f in (sample,heartbeat)]
    cpu=cg_value(cg,"cpu.stat","usage_usec");start=time.monotonic()
    for worker in workers:worker.start()
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(commands)) as pool:
            list(pool.map(call,commands))
    finally:
        stop.set()
        for worker in workers:worker.join()
    return dict(wall_s=round(time.monotonic()-start,3),cpu_s=round((cg_value(cg,"cpu.stat","usage_usec")-cpu)/1e6,3),
                peak_cgroup_bytes=max(x[0] for x in samples),peak_anon_bytes=max(x[1] for x in samples),
                heartbeat_p95_ms=round(sorted(jitter)[int(.95*(len(jitter)-1))],3) if jitter else None)
def main(case):
    w,h,iw,ih,d,audio=CASES[case];ow,oh=dims(w,h)
    cg=Path(os.environ["BENCH_CGROUP"])
    assert int((cg/"memory.max").read_text())==3800*1024*1024
    assert (cg/"cpu.max").read_text().split()==["400000","100000"]
    report={"case":case,"records":[],"errors":[],"limitations":["current uses production thread defaults","PyAV is video-only and same-resolution fixtures only","synthetic heartbeat is not UI"]}
    def save():Path("results.json").write_text(json.dumps(report,indent=2,allow_nan=False))
    save();fixture(w,h,iw,ih,d,audio)
    cli("ref.mkv",ow,oh,d,False,2,26,True)
    report["source_bytes"]=Path("source.mkv").stat().st_size
    report["reference_frames"]=(d+2)*30
    modes=["current","cli","native"]
    if not audio and (w,h)==(iw,ih)==(ow,oh):modes+=["pyav"]
    if case=="sanitizers":modes=["native"]
    plans=[]
    if case=="parallel":plans=[(m,n,t,26,r) for n in (1,2,3) for t in (1,2) for r in range(2) for m in (modes if r%2==0 else modes[::-1])]
    elif case=="stress":plans=[(m,3,2,26,r) for r in range(5) for m in ("cli","native")]
    elif case=="sanitizers":plans=[("native",1,2,26,0)]
    else:
        plans=[(m,1,2,26,r) for r in range(3) for m in (modes if r%2==0 else modes[::-1])]
        plans += [(m,1,2,crf,0) for crf in (28,30,32) for m in modes if m!="current"]
    if case=="hd":
        ff("-i","intro.mp4","-c:v","libx264","-preset","veryfast","-crf","26","-threads","2","-an","cached-intro.mp4")
        plans += [("cached",1,2,26,r) for r in range(3)]
        start=time.monotonic()
        ff("-ss","1","-i","source.mkv","-t",str(d),"-c","copy","fast-cut.mkv")
        p=probe("fast-cut.mkv")
        report["fast_copy"]={"wall_s":time.monotonic()-start,"duration":p["format"]["duration"],"bytes":Path("fast-cut.mkv").stat().st_size}
        ff("-xerror","-i","fast-cut.mkv","-f","null","-")
    for mode,n,t,crf,r in plans:
        outs=[f"{mode}-{n}-{t}-{crf}-{r}-{i}.mp4" for i in range(n)]
        cmds=[[sys.executable,__file__,"render",mode,o,str(ow),str(oh),str(d),str(int(audio)),str(t),str(crf)] for o in outs]
        try:
            stats=measure(cmds,cg)
            stats.update(mode=mode,parallel=n,threads_requested=t,crf=crf,repeat=r,outputs=[validate(o,ow,oh,d,audio) for o in outs],quality=quality(outs[0]))
            # JSON cannot represent infinity; a perfect lossless match is explicit.
            if stats["quality"]["psnr_db"]==float("inf"):stats["quality"]["psnr_db"]="inf"
            report["records"].append(stats);print("STAGE3_BENCH",json.dumps(stats),flush=True)
        except Exception as e:
            err=dict(mode=mode,parallel=n,threads=t,crf=crf,repeat=r,error=str(e))
            report["errors"].append(err);print("STAGE3_ERROR",json.dumps(err),flush=True)
        finally:
            for o in outs:
                Path(o).unlink(missing_ok=True);Path(o+".cut.mp4").unlink(missing_ok=True)
            save()
    if case in ("hd","stress"):
        for bad in (False,True):
            out="cancel.mp4"
            cmd=["./native","intro.mp4","missing.mkv" if bad else "source.mkv",out,"1",str(d),str(ow),str(oh),"2","26",str(int(audio))]
            p=subprocess.Popen(cmd,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
            if not bad:
                time.sleep(.15)
                if p.poll() is None:os.killpg(p.pid,signal.SIGTERM)
            try:p.wait(timeout=5)
            except subprocess.TimeoutExpired:os.killpg(p.pid,signal.SIGKILL);p.wait()
            report["bad_input_exit" if bad else "cancel_exit"]=p.returncode
            Path(out).unlink(missing_ok=True)
    report["memory_events"]=(cg/"memory.events").read_text()
    save();print("STAGE3_REPORT",json.dumps(report),flush=True)
    with open(os.environ["GITHUB_STEP_SUMMARY"],"a") as f:
        f.write("### "+case+"\n\n|Mode|Parallel|Threads requested|CRF|Wall s|CPU s|Anon MiB|Bytes|SSIM|PSNR|\n|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
        for r in report["records"]:
            f.write(f"|{r['mode']}|{r['parallel']}|{r['threads_requested']}|{r['crf']}|{r['wall_s']}|{r['cpu_s']}|{r['peak_anon_bytes']/1048576:.1f}|{r['outputs'][0]['bytes']}|{r['quality']['ssim']}|{r['quality']['psnr_db']}|\n")
        f.write("\nErrors: "+str(len(report["errors"]))+"\n")
    if report["errors"]:raise SystemExit(1)
if __name__=="__main__":
    if sys.argv[1]=="render":
        mode,out,w,h,d,audio,t,crf=sys.argv[2:]
        render(mode,out,int(w),int(h),int(d),bool(int(audio)),int(t),int(crf))
    else:main(sys.argv[1])
