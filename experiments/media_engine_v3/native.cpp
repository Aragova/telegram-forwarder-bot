// Isolated stage 3 prototype. Synthetic fixtures only.
extern "C" {
#include <libavcodec/avcodec.h>
#include <libavformat/avformat.h>
#include <libavfilter/avfilter.h>
#include <libavfilter/buffersink.h>
#include <libavutil/opt.h>
#include <libavutil/channel_layout.h>
}
#include <iostream>
#include <stdexcept>
#include <string>
#include <cstring>
#include <memory>

static void check(int rc,const char* where) {
    if(rc<0){char msg[AV_ERROR_MAX_STRING_SIZE];av_strerror(rc,msg,sizeof(msg));throw std::runtime_error(std::string(where)+": "+msg);}
}
struct State {
    AVFilterGraph* graph=nullptr;
    AVFormatContext* out=nullptr;
    AVCodecContext* video=nullptr;
    AVCodecContext* audio=nullptr;
    AVFrame* frame=nullptr;
    AVPacket* packet=nullptr;
    ~State(){
        av_frame_free(&frame);av_packet_free(&packet);
        avcodec_free_context(&video);avcodec_free_context(&audio);
        avfilter_graph_free(&graph);
        if(out){if(out->pb)avio_closep(&out->pb);avformat_free_context(out);}
    }
};
static void drain(State& s,AVCodecContext* enc,AVStream* stream){
    for(;;){
        int rc=avcodec_receive_packet(enc,s.packet);
        if(rc==AVERROR(EAGAIN)||rc==AVERROR_EOF)return;
        check(rc,"receive packet");
        av_packet_rescale_ts(s.packet,enc->time_base,stream->time_base);
        s.packet->stream_index=stream->index;
        check(av_interleaved_write_frame(s.out,s.packet),"write packet");
        av_packet_unref(s.packet);
    }
}
static AVStream* open_stream(State& s,AVCodecContext* c,const AVCodec* codec){
    if(s.out->oformat->flags&AVFMT_GLOBALHEADER)c->flags|=AV_CODEC_FLAG_GLOBAL_HEADER;
    check(avcodec_open2(c,codec,nullptr),"open encoder");
    AVStream* st=avformat_new_stream(s.out,nullptr);
    if(!st)throw std::runtime_error("stream allocation");
    st->time_base=c->time_base;
    if(c->codec_type==AVMEDIA_TYPE_VIDEO)st->avg_frame_rate=c->framerate;
    check(avcodec_parameters_from_context(st->codecpar,c),"stream parameters");
    return st;
}
int main(int argc,char** argv){
    if(argc!=11){std::cerr<<"usage: native intro source output start duration width height threads crf audio\n";return 2;}
    try{
        std::string intro=argv[1],source=argv[2],output=argv[3];
        int start=std::stoi(argv[4]),duration=std::stoi(argv[5]),w=std::stoi(argv[6]),h=std::stoi(argv[7]),threads=std::stoi(argv[8]),crf=std::stoi(argv[9]);
        bool audio=std::stoi(argv[10])!=0;
        if(start<0||duration<1||w<2||h<2||threads<1||threads>4||crf<0||crf>51)throw std::runtime_error("invalid arguments");
        for(auto path:{intro,source})if(path.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-")!=std::string::npos)throw std::runtime_error("invalid fixture path");
        av_log_set_level(AV_LOG_ERROR);
        State s;
        const std::string f=",scale="+std::to_string(w)+":"+std::to_string(h)+":force_original_aspect_ratio=decrease,pad="+std::to_string(w)+":"+std::to_string(h)+":(ow-iw)/2:(oh-ih)/2,setsar=1,format=yuv420p";
        const std::string movie=":dec_threads="+std::to_string(threads);
        // Fixtures are CFR 30 fps; exact frame windows, no seek shortcut.
        std::string desc="movie="+intro+movie+",setpts=N/(30*TB),trim=end_frame=60,setpts=N/(30*TB)"+f+"[i];movie="+source+movie+",setpts=N/(30*TB),trim=start_frame="+std::to_string(start*30)+":end_frame="+std::to_string((start+duration)*30)+",setpts=N/(30*TB)"+f+"[m];[i][m]concat=n=2:v=1:a=0,buffersink";
        if(audio)desc+=";amovie="+source+movie+",aresample=48000,aformat=sample_fmts=fltp:sample_rates=48000:channel_layouts=stereo,atrim=start_sample="+std::to_string(start*48000)+":end_sample="+std::to_string((start+duration)*48000)+",asetpts=N/SR/TB,adelay=2000:all=1,apad,atrim=end_sample="+std::to_string((duration+2)*48000)+",asetpts=N/SR/TB,asetnsamples=n=1024:p=0,abuffersink";
        s.graph=avfilter_graph_alloc();
        if(!s.graph)throw std::runtime_error("graph allocation");
        s.graph->nb_threads=threads;
        AVFilterInOut *inputs=nullptr,*outputs=nullptr;
        int rc=avfilter_graph_parse2(s.graph,desc.c_str(),&inputs,&outputs);
        bool open=inputs||outputs;
        avfilter_inout_free(&inputs);avfilter_inout_free(&outputs);
        check(rc,"parse graph");
        if(open)throw std::runtime_error("unconnected graph");
        check(avfilter_graph_config(s.graph,nullptr),"graph config");
        AVFilterContext *vs=nullptr,*as=nullptr;
        for(unsigned i=0;i<s.graph->nb_filters;i++){
            auto* c=s.graph->filters[i];
            if(!strcmp(c->filter->name,"buffersink"))vs=c;
            if(!strcmp(c->filter->name,"abuffersink"))as=c;
        }
        if(!vs||(audio&&!as))throw std::runtime_error("missing sink");
        check(avformat_alloc_output_context2(&s.out,nullptr,"mp4",output.c_str()),"output context");
        const AVCodec* vc=avcodec_find_encoder_by_name("libx264");
        if(!vc)throw std::runtime_error("missing x264");
        s.video=avcodec_alloc_context3(vc);
        if(!s.video)throw std::runtime_error("video allocation");
        auto* v=s.video;
        v->width=w;v->height=h;v->pix_fmt=AV_PIX_FMT_YUV420P;v->time_base={1,30};v->framerate={30,1};v->sample_aspect_ratio={1,1};v->thread_count=threads;
        check(av_opt_set(v->priv_data,"preset","veryfast",0),"preset");
        check(av_opt_set(v->priv_data,"crf",std::to_string(crf).c_str(),0),"crf");
        AVStream* vst=open_stream(s,v,vc);
        AVStream* ast=nullptr;
        if(audio){
            const AVCodec* ac=avcodec_find_encoder(AV_CODEC_ID_AAC);
            if(!ac)throw std::runtime_error("missing AAC");
            s.audio=avcodec_alloc_context3(ac);
            if(!s.audio)throw std::runtime_error("audio allocation");
            auto* a=s.audio;
            a->sample_rate=48000;a->sample_fmt=AV_SAMPLE_FMT_FLTP;a->time_base={1,48000};a->bit_rate=96000;a->thread_count=threads;
            av_channel_layout_default(&a->ch_layout,2);
            ast=open_stream(s,a,ac);
        }
        check(avio_open(&s.out->pb,output.c_str(),AVIO_FLAG_WRITE),"open output");
        AVDictionary* options=nullptr;
        av_dict_set(&options,"movflags","+faststart",0);
        rc=avformat_write_header(s.out,&options);av_dict_free(&options);check(rc,"header");
        s.frame=av_frame_alloc();s.packet=av_packet_alloc();
        if(!s.frame||!s.packet)throw std::runtime_error("frame allocation");
        int64_t frames=0,samples=0;
        bool vd=false,ad=!audio;
        while(!vd||!ad){
            bool choose_video=!vd&&(ad||frames*1600<=samples);
            auto* sink=choose_video?vs:as;
            auto* enc=choose_video?s.video:s.audio;
            auto* stream=choose_video?vst:ast;
            rc=av_buffersink_get_frame(sink,s.frame);
            if(rc==AVERROR_EOF){
                if(choose_video)vd=true;else ad=true;
                check(avcodec_send_frame(enc,nullptr),"flush encoder");drain(s,enc,stream);continue;
            }
            check(rc,"filter frame");
            if(choose_video){s.frame->pts=frames++;s.frame->pict_type=AV_PICTURE_TYPE_NONE;}
            else{s.frame->pts=samples;samples+=s.frame->nb_samples;}
            check(avcodec_send_frame(enc,s.frame),"encode frame");drain(s,enc,stream);av_frame_unref(s.frame);
        }
        if(frames!=(duration+2)*30LL||(audio&&samples!=(duration+2)*48000LL))throw std::runtime_error("unexpected frame/sample count "+std::to_string(frames)+"/"+std::to_string(samples));
        check(av_write_trailer(s.out),"trailer");
        std::cout<<"NATIVE_FRAMES "<<frames<<" AUDIO_SAMPLES "<<samples<<"\n";
        return 0;
    }catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}
}
