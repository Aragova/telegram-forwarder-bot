"""Experimental benchmark only; synthetic local fixtures, never Telegram."""
import asyncio, concurrent.futures, json, os, re, statistics, subprocess, sys, threading, time
from pathlib import Path
from fractions import Fraction

CASES = {
    "h264-hd-2m": ("libx264", "1280x720", 120, 25, False, False),
    "h264-fhd-30m-large": ("libx264", "1920x1080", 1800, 120, False, True),
    "hevc-5m": ("libx265", "1280x720", 300, 25, False, False),
    "vp9-15m": ("libvpx-vp9", "1280x720", 900, 25, False, False),
    "av1-2m": ("libaom-av1", "640x360", 120, 25, False, False),
    "vertical-audio": ("libx264", "720x1280", 120, 25, True, False),
    "parallel": ("libx264", "1280x720", 120, 25, False, False),
}
def run(args, timeout=600, capture=False):
    return subprocess.run([str(x) for x in args], check=True, timeout=timeout,
                          stdout=subprocess.PIPE if capture else None,
                          stderr=subprocess.PIPE if capture else None, text=True)
def ff(*args, capture=False):
    return run(["ffmpeg","-hide_banner","-loglevel","error","-nostdin","-y",*args],capture=capture)
def probe(path):
    return json.loads(run(["ffprobe","-v","error","-show_streams","-show_format","-of","json",path],capture=True).stdout)
def make_source(codec,size,seconds,audio,large):
    options = {
        "libx264":["-preset","veryfast"],
        "libx265":["-preset","ultrafast","-x265-params","pools=2:frame-threads=2"],
        "libvpx-vp9":["-deadline","realtime","-cpu-used","6"],
        "libaom-av1":["-cpu-used","8","-row-mt","1"],
    }[codec]
    if large:
        options += ["-b:v","8900k","-minrate","8900k","-maxrate","8900k","-bufsize","17800k","-x264-params","nal-hrd=cbr"]
    else:
        options += ["-crf","23"]
        if codec in ("libvpx-vp9","libaom-av1"): options += ["-b:v","0"]
    sound = ["-f","lavfi","-i","sine=frequency=440:sample_rate=48000:duration=10","-c:a","aac","-ac","2"] if audio else ["-an"]
    ff("-f","lavfi","-i",f"testsrc2=size={size}:rate=30:duration=10",*sound,
       "-c:v",codec,*options,"-g","30","-threads","4","-pix_fmt","yuv420p","base.mkv")
    ff("-stream_loop",str(seconds//10-1),"-i","base.mkv","-t",str(seconds),"-c","copy","source.mkv")
    ff("-f","lavfi","-i","testsrc2=size=640x360:rate=30:duration=2","-c:v","libx264","-preset","veryfast","-threads","2","-pix_fmt","yuv420p","intro.mp4")
def profile_for(size):
    w,h=map(int,size.split("x"))
    return (720,1280) if h>w else (1280,720) if w>=1920 or h>=1080 else (w,h)
def graph(w,h,clip,audio):
    fmt=f"scale={w}:{h}:force_original_aspect_ratio=decrease,pad={w}:{h}:(ow-iw)/2:(oh-ih)/2,setsar=1,fps=30,format=yuv420p"
    v=f"[0:v]trim=duration=2,setpts=PTS-STARTPTS,{fmt}[i];[1:v]trim=duration={clip},setpts=PTS-STARTPTS,{fmt}[m];[i][m]concat=n=2:v=1:a=0[v]"
    if audio: v+=f";[1:a]atrim=duration={clip},asetpts=PTS-STARTPTS,aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,adelay=2000:all=1[a]"
    return v
def render_cli(out,start,clip,w,h,audio,reference=False):
    args=["-i","intro.mp4","-ss",str(start),"-i","source.mkv","-filter_complex",graph(w,h,clip,audio and not reference),"-map","[v]"]
    if audio and not reference: args += ["-map","[a]","-c:a","aac","-b:a","96k","-ar","48000","-ac","2"]
    else: args += ["-an"]
    if reference: args += ["-t","8","-c:v","ffv1","-threads","2"]
    else: args += ["-r","30","-fps_mode","cfr","-c:v","libx264","-preset","veryfast","-crf","26","-movflags","+faststart"]
    ff(*args,out)
async def render_current(out,start,clip):
    from app.video_processor import VideoProcessor
    p=VideoProcessor(bot=object())
    p.min_free_space_gb=0
    info=await p.get_video_info("source.mkv",use_cache=False)
    assert info
    profile=p._get_processing_profile(info)
    cut=out+".cut.mp4"
    assert await p.cut_video_accurate("source.mkv",cut,start,clip,info,profile)
    intro=await p.create_intro_matching_video("intro.mp4",profile,2)
    assert intro
    assert await p.concat_videos_safe(intro,cut,out,profile,info["has_audio"],expected_duration=clip+2)
    print("INTERMEDIATE_BYTES",os.path.getsize(cut)+os.path.getsize(intro),flush=True)
    Path(cut).unlink()
    Path(intro).unlink()
def render(mode,out,start,clip,w,h,audio):
    if mode=="current": asyncio.run(render_current(out,start,clip))
    elif mode=="onepass": render_cli(out,start,clip,w,h,audio)
    else: run(["./native","intro.mp4","source.mkv",out,start,clip,w,h,30])
def validate(out,w,h,clip,audio):
    data=probe(out)
    v=next(x for x in data["streams"] if x["codec_type"]=="video")
    assert (v["width"],v["height"],v["pix_fmt"])==(w,h,"yuv420p"),v
    assert Fraction(v["avg_frame_rate"])==30,v
    assert abs(float(v["duration"])-(clip+2))<0.20,v
    assert abs(int(v["nb_frames"])-(clip+2)*30)<=2,v
    a=[x for x in data["streams"] if x["codec_type"]=="audio"]
    assert bool(a)==audio
    if audio:
        assert abs(float(a[0]["duration"])-float(v["duration"]))<0.25,a
        silence=run(["ffmpeg","-hide_banner","-nostdin","-i",out,"-t","4","-vn","-af","silencedetect=noise=-40dB:d=0.5","-f","null","-"],capture=True).stderr
        end=re.search(r"silence_end: ([0-9.]+)",silence)
        assert end and abs(float(end.group(1))-2)<0.2,silence
    ff("-xerror","-i",out,"-f","null","-")
    return {"bytes":Path(out).stat().st_size,"duration":float(v["duration"]),"frames":int(v["nb_frames"])}
def quality(out):
    graphq="[0:v]setpts=PTS-STARTPTS,split[r1][r2];[1:v]setpts=PTS-STARTPTS,split[t1][t2];[r1][t1]ssim=shortest=1[s];[r2][t2]psnr=shortest=1[p]"
    log=run(["ffmpeg","-hide_banner","-nostdin","-i","ref.mkv","-i",out,"-filter_complex",graphq,"-map","[s]","-map","[p]","-t","8","-f","null","-"],capture=True).stderr
    s=re.search(r"All:([0-9.]+)",log); p=re.search(r"average:([0-9.]+|inf)",log)
    assert s and p,log[-2000:]
    result={"ssim":float(s.group(1)),"psnr_db":float(p.group(1)) if p.group(1)!="inf" else "inf","sample_seconds":8}
    if "libvmaf" in run(["ffmpeg","-hide_banner","-filters"],capture=True).stdout:
        try:
            log=run(["ffmpeg","-hide_banner","-nostdin","-i",out,"-i","ref.mkv","-lavfi","[0:v]setpts=PTS-STARTPTS[t];[1:v]setpts=PTS-STARTPTS[r];[t][r]libvmaf=shortest=1","-t","8","-f","null","-"],capture=True).stderr
            m=re.search(r"VMAF score: ([0-9.]+)",log)
            result["vmaf"]=float(m.group(1)) if m else "not reported"
        except subprocess.CalledProcessError:
            result["vmaf"]="filter failed"
    else: result["vmaf"]="unavailable in runner FFmpeg"
    return result
def cg_value(cg,name,key=None):
    raw=(cg/name).read_text()
    if key is None: return int(raw.strip())
    return int(dict(line.split()[:2] for line in raw.splitlines())[key])
def measure(commands,cg):
    samples=[]; stop=threading.Event()
    def sample():
        while not stop.is_set():
            samples.append((cg_value(cg,"memory.current"),cg_value(cg,"memory.stat","anon")))
            stop.wait(0.05)
    thread=threading.Thread(target=sample,daemon=True)
    cpu=cg_value(cg,"cpu.stat","usage_usec")
    t=time.monotonic(); thread.start()
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(commands)) as pool:
            result=list(pool.map(lambda cmd:run(cmd),commands))
    finally:
        stop.set(); thread.join()
    return {"wall_s":round(time.monotonic()-t,3),"cpu_s":round((cg_value(cg,"cpu.stat","usage_usec")-cpu)/1e6,3),
            "peak_sampled_cgroup_bytes":max(x[0] for x in samples),"peak_sampled_anon_bytes":max(x[1] for x in samples)}
def main(case):
    codec,size,seconds,clip,audio,large=CASES[case]
    w,h=profile_for(size)
    start=(seconds//20)*10
    if start+clip>=seconds: start=10
    cg=Path(os.environ["BENCH_CGROUP"])
    assert int((cg/"memory.max").read_text())==3800*1024*1024
    assert (cg/"cpu.max").read_text().split()==["400000","100000"]
    report={"case":case,"codec":codec,"source_seconds_requested":seconds,"clip_seconds":clip,"seek_seconds":start,"audio":audio,"output_resolution":[w,h],"records":[],"errors":[]}
    def save():
        Path("results.json").write_text(json.dumps(report,indent=2))
    save()
    make_source(codec,size,seconds,audio,large)
    report["source_bytes"]=Path("source.mkv").stat().st_size
    report["source_seconds_measured"]=float(probe("source.mkv")["format"]["duration"])
    render_cli("ref.mkv",start,clip,w,h,False,reference=True)
    modes=["current","onepass"] if audio else ["current","onepass","native"]
    for count in ([1,2,3] if case=="parallel" else [1]):
        repeats=2 if case!="parallel" else 1
        for rep in range(repeats):
            for mode in (modes if rep%2==0 else list(reversed(modes))):
                outs=[f"{mode}-{count}-{rep}-{i}.mp4" for i in range(count)]
                cmds=[[sys.executable,__file__,"render",mode,out,str(start),str(clip),str(w),str(h),str(int(audio))] for out in outs]
                try:
                    record=measure(cmds,cg)
                    record.update(mode=mode,parallel=count,repeat=rep,outputs=[validate(o,w,h,clip,audio) for o in outs],quality=quality(outs[0]))
                    report["records"].append(record)
                    print("STAGE2_BENCH",json.dumps(record),flush=True)
                except Exception as exc:
                    report["errors"].append({"mode":mode,"parallel":count,"repeat":rep,"error":str(exc)[:1200]})
                    print("STAGE2_ERROR",mode,str(exc)[:1200],flush=True)
                finally:
                    for o in outs:
                        Path(o).unlink(missing_ok=True)
                    save()
    if not audio:
        process=subprocess.Popen(["./native","intro.mp4","source.mkv","cancel.mp4",str(start),str(clip),str(w),str(h),"30"],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        time.sleep(0.3)
        if process.poll() is None:
            process.terminate()
            try: process.wait(timeout=5)
            except subprocess.TimeoutExpired: process.kill(); process.wait()
            report["native_cancel_returncode"]=process.returncode
        else: report["native_cancel_returncode"]="completed before cancellation"
        Path("cancel.mp4").unlink(missing_ok=True)
    report["cgroup_memory_events"]=(cg/"memory.events").read_text()
    save()
    print("STAGE2_REPORT",json.dumps(report),flush=True)
    with open(os.environ["GITHUB_STEP_SUMMARY"],"a") as f:
        f.write("### "+case+"\n\nSource bytes: "+str(report["source_bytes"])+"; clip seconds: "+str(clip)+"\n\n")
        f.write("|Mode|Concurrent|Wall s|CPU s|Peak anon MiB|SSIM|PSNR dB|\n|---|---:|---:|---:|---:|---:|---:|\n")
        for r in report["records"]:
            f.write(f"|{r['mode']}|{r['parallel']}|{r['wall_s']}|{r['cpu_s']}|{r['peak_sampled_anon_bytes']/1048576:.1f}|{r['quality']['ssim']}|{r['quality']['psnr_db']}|\n")
        f.write("\nErrors: "+str(len(report["errors"]))+"\n")
    if report["errors"]: raise SystemExit(1)
if __name__=="__main__":
    if sys.argv[1]=="render":
        mode,out,start,clip,w,h,audio=sys.argv[2:]
        render(mode,out,int(start),int(clip),int(w),int(h),bool(int(audio)))
    else: main(sys.argv[1])
