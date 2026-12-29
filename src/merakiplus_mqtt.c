/* merakiplus_mqtt.c — Meraki+ MQTT helper: PUBLISH-ONLY MQTT 3.1.1 client for Home Assistant and other consumers.
 *
 *   merakiplus_mqtt <mqtt.conf> <status-file> [<log-file>]   stdin = the UI's read-only feed (one record per line)
 *   merakiplus_mqtt --discovery <mqtt.conf> [<info-json>]     print the Home Assistant discovery document and exit
 *   merakiplus_mqtt --find <interface> <result-file>         one search for a broker or Home Assistant (mDNS), then a knock on each
 *   merakiplus_mqtt --try <result-file>                       one login test; stdin = the settings in mqtt.conf's format, never saved
 *   merakiplus_mqtt --selftest                                (host build with -DMQTT_SELFTEST: address check, packets)
 *
 * docs/integrations.md §4.4, §6 and §7 are the contract. In short:
 *
 *  - READ-ONLY + OUTBOUND-ONLY. The helper is a client. It never binds, listens or accepts. It builds exactly four MQTT
 *    packet types: CONNECT, PUBLISH, PINGREQ, DISCONNECT (mq_out() refuses every other type). It has no code that builds a
 *    subscription, so nothing on the network can reach the UI or the coffee machine's controller through it. From the broker
 *    it accepts only CONNACK, PUBACK and PINGRESP; ANY other packet (including a PUBLISH) ends the connection.
 *  - ONE-WAY FEED. The UI starts this process with one end of a socketpair as stdin and shuts down its own receiving
 *    direction, so the kernel refuses anything this process writes back. The helper only reads it. When it reaches EOF (the
 *    UI ended, or MQTT was switched off) it publishes "offline", disconnects cleanly and exits.
 *  - THE SEARCH ASKS, IT DOES NOT LISTEN. --find sends two questions (_mqtt._tcp, _home-assistant._tcp) to the mDNS group from an
 *    ordinary port; the answers come back to that port alone (RFC 6762 §6.7). It joins no multicast group, binds no port and ends
 *    after 3 s. Only an address in the interface's own subnet counts, and a name is text of at most 63 bytes, never a path or a format.
 *    It connects only to what answered: the announced broker, or port 1883 at Home Assistant's address. It never tries other addresses.
 *  - LOCAL BROKER ONLY. The broker address must be private (10/8, 172.16/12, 192.168/16), link-local (169.254/16, fe80::/10),
 *    unique-local (fc00::/7) or loopback. Anything else is refused before a connection is attempted; there is no override.
 *  - NO SECRETS IN THE DATA. Payloads are the UI's feed lines (named fields only) and the discovery document built here
 *    from fixed text + the random id. The password is sent only inside CONNECT and is never logged or written anywhere.
 *  - BOUNDED. Static buffers only (about 150 KB), no heap of its own, no spooling to flash or /tmp; a 2 x 8 KB log in /tmp.
 *
 * Topics (base = merakiplus, id = the random id in mqtt.conf):
 *   <base>/<id>/availability   online / offline (retained; "offline" is also the last will)
 *   <base>/<id>/info           merakiplus.info/1   retained, QoS 1, sent on every connect
 *   <base>/<id>/state          merakiplus.state/1  retained, QoS 0
 *   <base>/<id>/live           merakiplus.live/1   QoS 0, only while connected (dropped otherwise); its closing record retained, QoS 1
 *   <base>/<id>/event          merakiplus.event/1  QoS 1, queued (32) while disconnected, resent until PUBACK
 *   <base>/<id>/shot           merakiplus.shot/1   retained, QoS 1: the summary (no curve; Home Assistant attributes)
 *   <base>/<id>/shot/full      the same record with its curve, retained, QoS 1
 *   <base>/<id>/recipe         merakiplus.recipe/1 retained, QoS 1
 *   <base>/<id>/maintenance    merakiplus.maintenance/1   retained, QoS 1
 * A feed line names its topic: "<topic below base/id>\t<JSON>\n".
 *   <discovery_prefix>/device/merakiplus_<id>/config   Home Assistant device discovery (retained, QoS 1)
 *
 * Status file (read by the UI for SYSTEM › MQTT, written atomically, RAM-backed /tmp):
 *   "mqtt1 <state> <published> <dropped> <reconnects> <last publish, CLOCK_MONOTONIC s> <error>\n"
 *
 * Build (device): zig cc -target arm-linux-musleabihf -mcpu=cortex_a7 -static -O2 -s -o merakiplus_mqtt src/merakiplus_mqtt.c
 * Build (host):   zig cc -O2 -o merakiplus_mqtt_host src/merakiplus_mqtt.c            (tests/test_mqtt.py: mock broker)
 * Build (test):   zig cc -DMQTT_SELFTEST -O2 -o merakiplus_mqtt_selftest src/merakiplus_mqtt.c && ./merakiplus_mqtt_selftest
 */
#define _GNU_SOURCE 1
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <stdarg.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <time.h>
#include <poll.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <net/if.h>
#include <sys/ioctl.h>

#define MQ_VERSION "1"
#define LINE_MAX_B  16384      /* one feed line (a full shot record is at most ~8 KB) */
#define EV_MAX_B    1024       /* one event record */
#define EV_RING     32         /* queued events while disconnected / awaiting PUBACK */
#define KEEPALIVE_S 30
#define CONN_TMO_MS 5000
#define PING_TMO_MS 10000
#define BACKOFF0_MS 2000
#define BACKOFF_MAX_MS 60000
#define STATUS_MS   5000
#define LOG_CAP     8192

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

/* ---------------- configuration (mqtt.conf, owned by Meraki+; never config.json) ---------------- */
static struct {
    int enabled, port, discovery, live;
    char host[64], user[64], pass[96], id[25], base[33], prefix[33];
} cf;
static char conf_err[48]="";

static char* trim(char*s){ while(*s==' '||*s=='\t') s++; char*e=s+strlen(s); while(e>s&&(e[-1]==' '||e[-1]=='\t'||e[-1]=='\r')) *--e=0; return s; }
/* allowed characters: an MQTT topic level must not contain + # / (base may contain /), no control characters */
static int ok_chars(const char*s,const char*extra,int minl,int maxl){
    int n=(int)strlen(s); if(n<minl||n>maxl) return 0;
    for(const char*p=s;*p;p++){ unsigned char c=(unsigned char)*p;
        if((c>='a'&&c<='z')||(c>='0'&&c<='9')||c=='_'||c=='-'||(c>='A'&&c<='Z')) continue;
        if(extra&&strchr(extra,c)) continue;
        return 0; }
    return 1;
}
static int conf_read(int fd);
static int conf_load(const char*path){ int fd=open(path,O_RDONLY); if(fd<0){ snprintf(conf_err,sizeof conf_err,"no_config"); return 0; } int ok=conf_read(fd); close(fd); return ok; }
static int conf_read(int fd){
    memset(&cf,0,sizeof cf); cf.port=1883; cf.discovery=1; cf.live=1;
    snprintf(cf.base,sizeof cf.base,"merakiplus"); snprintf(cf.prefix,sizeof cf.prefix,"homeassistant");
    char b[2048]; int n=0; for(ssize_t r;n<(int)sizeof b-1&&(r=read(fd,b+n,sizeof b-1-(size_t)n))>0;) n+=(int)r;
    if(n<=0){ snprintf(conf_err,sizeof conf_err,"no_config"); return 0; } b[n]=0;
    for(char*l=strtok(b,"\n");l;l=strtok(NULL,"\n")){
        char*e=strchr(l,'='), *h=strchr(l,'#');
        if(e&&(!h||h>e)){ char kb[16]; size_t kl=(size_t)(e-l); if(kl<sizeof kb){ memcpy(kb,l,kl); kb[kl]=0;   /* the password is the rest of its line: '#' and spaces belong to it */
            if(!strcmp(trim(kb),"pass")){ const char*v=e+1; if(*v==' ') v++; snprintf(cf.pass,sizeof cf.pass,"%s",v); size_t n_=strlen(cf.pass); if(n_&&cf.pass[n_-1]=='\r') cf.pass[n_-1]=0; continue; } } }
        if(h) *h=0;
        e=strchr(l,'='); if(!e) continue; *e++=0; char*k=trim(l), *v=trim(e);
        if(!strcmp(k,"enabled")) cf.enabled=atoi(v)==1;
        else if(!strcmp(k,"host")) snprintf(cf.host,sizeof cf.host,"%s",v);
        else if(!strcmp(k,"port")) cf.port=atoi(v);
        else if(!strcmp(k,"user")) snprintf(cf.user,sizeof cf.user,"%s",v);
        else if(!strcmp(k,"id")) snprintf(cf.id,sizeof cf.id,"%s",v);
        else if(!strcmp(k,"base")) snprintf(cf.base,sizeof cf.base,"%s",v);
        else if(!strcmp(k,"discovery")) cf.discovery=atoi(v)==1;
        else if(!strcmp(k,"discovery_prefix")) snprintf(cf.prefix,sizeof cf.prefix,"%s",v);
        else if(!strcmp(k,"live")) cf.live=atoi(v)==1;
    }
    memset(b,0,sizeof b);                                               /* the password does not stay in a stack buffer */
    if(!cf.enabled){ snprintf(conf_err,sizeof conf_err,"disabled"); return 0; }
    if(!cf.host[0]||!ok_chars(cf.host,".:",1,63)){ snprintf(conf_err,sizeof conf_err,"bad_host"); return 0; }
    if(cf.port<1||cf.port>65535){ snprintf(conf_err,sizeof conf_err,"bad_port"); return 0; }
    if(!ok_chars(cf.id,NULL,1,12)){ snprintf(conf_err,sizeof conf_err,"bad_id"); return 0; }
    if(!ok_chars(cf.base,"/",1,32)||cf.base[0]=='/'||cf.base[strlen(cf.base)-1]=='/'){ snprintf(conf_err,sizeof conf_err,"bad_base"); return 0; }
    if(!ok_chars(cf.prefix,NULL,1,32)){ snprintf(conf_err,sizeof conf_err,"bad_prefix"); return 0; }
    if(cf.user[0]&&!ok_chars(cf.user,".@",1,63)){ snprintf(conf_err,sizeof conf_err,"bad_user"); return 0; }
    for(const char*p=cf.pass;*p;p++) if((unsigned char)*p<32){ snprintf(conf_err,sizeof conf_err,"bad_pass"); return 0; }
    return 1;
}

/* ---------------- the local-broker rule (R3): private, link-local, unique-local or loopback only ---------------- */
static int v4_local(uint32_t a){                                         /* host byte order */
    return (a>>24)==10 || (a>>20)==((172u<<4)|1) || (a>>16)==((192u<<8)|168) || (a>>16)==((169u<<8)|254) || (a>>24)==127;
}
static int addr_local(const struct sockaddr*sa){
    if(sa->sa_family==AF_INET) return v4_local(ntohl(((const struct sockaddr_in*)sa)->sin_addr.s_addr));
    if(sa->sa_family==AF_INET6){
        const uint8_t*b=((const struct sockaddr_in6*)sa)->sin6_addr.s6_addr;
        static const uint8_t lo[16]={0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,1};
        if(!memcmp(b,lo,16)) return 1;                                   /* ::1 */
        if((b[0]&0xFE)==0xFC) return 1;                                  /* fc00::/7 unique-local */
        if(b[0]==0xFE&&(b[1]&0xC0)==0x80) return 1;                      /* fe80::/10 link-local */
        static const uint8_t mp[12]={0,0,0,0,0,0,0,0,0,0,0xFF,0xFF};     /* ::ffff:a.b.c.d -> the IPv4 rule */
        if(!memcmp(b,mp,12)) return v4_local(((uint32_t)b[12]<<24)|((uint32_t)b[13]<<16)|((uint32_t)b[14]<<8)|b[15]);
        return 0;
    }
    return 0;
}

/* ---------------- clock, log, status ---------------- */
static int64_t mono_ms(void){ struct timespec t; clock_gettime(CLOCK_MONOTONIC,&t); return (int64_t)t.tv_sec*1000+t.tv_nsec/1000000; }
static char log_path[256]="", status_path[256]="";
static void lg(const char*fmt,...){
    if(!log_path[0]) return;
    struct stat st; if(stat(log_path,&st)==0&&st.st_size>LOG_CAP){ char o[270]; snprintf(o,sizeof o,"%s.1",log_path); rename(log_path,o); }
    FILE*f=fopen(log_path,"a"); if(!f) return;
    fprintf(f,"%lld ",(long long)(mono_ms()/1000)); va_list ap; va_start(ap,fmt); vfprintf(f,fmt,ap); va_end(ap); fputc('\n',f); fclose(f);
}
enum { ST_STARTING=0, ST_CONNECTING, ST_CONNECTED, ST_WAITING, ST_NOTLOCAL, ST_CONFIG, ST_AUTH, ST_STOPPED };
static const char*const ST_KEY[]={"starting","connecting","connected","waiting","not_local","config","auth","stopped"};
static struct { int state; long n_pub, n_drop, n_reconn, n_pub_w; int64_t last_pub_ms; char err[48]; int64_t t_written; } st;
static void status_write(int64_t now){
    if(!status_path[0]) return;
    char tmp[270], b[200]; snprintf(tmp,sizeof tmp,"%s.tmp",status_path);
    int n=snprintf(b,sizeof b,"mqtt1 %s %ld %ld %ld %.1f %s\n",ST_KEY[st.state],st.n_pub,st.n_drop,st.n_reconn,
                   st.last_pub_ms>0?(double)st.last_pub_ms/1000.0:-1.0,st.err[0]?st.err:"-");
    int fd=open(tmp,O_WRONLY|O_CREAT|O_TRUNC,0644); if(fd<0) return;
    int w=(int)write(fd,b,(size_t)n); close(fd);
    if(w==n) rename(tmp,status_path); else unlink(tmp);
    st.t_written=now; st.n_pub_w=st.n_pub;
}
static void set_state(int s,const char*err,int64_t now){
    if(st.state!=s||(err&&strcmp(err,st.err))){ st.state=s; snprintf(st.err,sizeof st.err,"%s",err?err:""); status_write(now); }
}

/* ---------------- MQTT 3.1.1 encoding (outgoing: CONNECT, PUBLISH, PINGREQ, DISCONNECT — nothing else) ---------------- */
#define P_CONNECT    0x10
#define P_CONNACK    0x20
#define P_PUBLISH    0x30
#define P_PUBACK     0x40
#define P_PINGREQ    0xC0
#define P_PINGRESP   0xD0
#define P_DISCONNECT 0xE0
static uint8_t txb[LINE_MAX_B+512];
static int put_len(uint8_t*o,int n){ int k=0; do{ uint8_t d=(uint8_t)(n%128); n/=128; if(n) d|=0x80; o[k++]=d; }while(n&&k<4); return k; }
static int put_str(uint8_t*o,const char*s,int n){ o[0]=(uint8_t)(n>>8); o[1]=(uint8_t)n; memcpy(o+2,s,(size_t)n); return n+2; }
/* the ONLY place a packet header is made: the type must be one of the four this client may send */
static int mq_out(uint8_t*o,uint8_t first,int rem){
    uint8_t t=first&0xF0;
    if(t!=P_CONNECT&&t!=P_PUBLISH&&t!=P_PINGREQ&&t!=P_DISCONNECT) return -1;
    o[0]=first; return 1+put_len(o+1,rem);
}
static int build_connect(uint8_t*o,const char*cid,const char*will_t,const char*will_m,const char*user,const char*pass,int ka){
    uint8_t vh[10]={0,4,'M','Q','T','T',4,0,(uint8_t)(ka>>8),(uint8_t)ka};
    vh[7]=will_t?0x02|0x04|0x08|0x20:0x02;                               /* clean session, will, will QoS 1, will retain (a test login has no will) */
    if(user&&user[0]){ vh[7]|=0x80; if(pass&&pass[0]) vh[7]|=0x40; }
    int lc=(int)strlen(cid), lt=will_t?(int)strlen(will_t):0, lm=will_t?(int)strlen(will_m):0, lu=user?(int)strlen(user):0, lp=pass?(int)strlen(pass):0;
    int rem=10+2+lc+(will_t?2+lt+2+lm:0)+((vh[7]&0x80)?2+lu:0)+((vh[7]&0x40)?2+lp:0);
    int k=mq_out(o,P_CONNECT,rem); if(k<0) return -1;
    memcpy(o+k,vh,10); k+=10; k+=put_str(o+k,cid,lc);
    if(will_t){ k+=put_str(o+k,will_t,lt); k+=put_str(o+k,will_m,lm); }
    if(vh[7]&0x80) k+=put_str(o+k,user,lu);
    if(vh[7]&0x40) k+=put_str(o+k,pass,lp);
    return k;
}
static int build_publish(uint8_t*o,int cap,const char*topic,const char*pl,int pn,int qos,int retain,int dup,uint16_t pid){
    int lt=(int)strlen(topic), rem=2+lt+(qos?2:0)+pn;
    if(rem+5>cap) return -1;
    int k=mq_out(o,(uint8_t)(P_PUBLISH|(dup?8:0)|(qos<<1)|(retain?1:0)),rem); if(k<0) return -1;
    k+=put_str(o+k,topic,lt);
    if(qos){ o[k++]=(uint8_t)(pid>>8); o[k++]=(uint8_t)pid; }
    memcpy(o+k,pl,(size_t)pn); return k+pn;
}

/* ---------------- the Home Assistant discovery document (§7): fixed text + the random id; no command topics ---------------- */
static char info_ui[24]="", info_fw[24]="";
/* copies a string value of "key" out of a JSON line into o, keeping only [A-Za-z0-9 ._-] (bounded, no parsing beyond that) */
static void json_pick(const char*line,const char*key,char*o,size_t on){
    char pat[48]; snprintf(pat,sizeof pat,"\"%s\":\"",key); const char*p=strstr(line,pat); size_t k=0; o[0]=0;
    if(!p) return; p+=strlen(pat);
    while(*p&&*p!='"'&&k+1<on){ char c=*p++; if((c>='A'&&c<='Z')||(c>='a'&&c<='z')||(c>='0'&&c<='9')||c=='.'||c=='-'||c=='_'||c==' ') o[k++]=c; }
    o[k]=0;
}
typedef struct { const char*key,*uid,*platform,*name,*topic,*tpl,*dev_class,*unit,*state_class,*extra; int diag, off, prec; } Ent;
#define ACT_OPTS "[\"idle\",\"grind\",\"brew\",\"water\",\"steam\",\"brew_steam\"]"
#define EV_TYPES "[\"shot_start\",\"shot_end\",\"shot_finished\",\"grind_end\",\"steam_end\",\"water_end\",\"brew_ready\",\"steam_ready\"," \
                 "\"water_low\",\"water_ok\",\"fault\",\"fault_cleared\"]"
/* A key that is missing from a record means "not reported" (§5.1). Home Assistant ignores an EMPTY numeric value and would keep showing the
 * previous one (the last shot's ratio, say), so every template turns a missing key into None = "unknown". */
/* prec: the decimals Home Assistant shows (it rounds a weight to whole grams by itself); -1 = not a number */
#define V_(k) "{{ value_json." k " | default(none) }}"
#define B_(k) "{{ none if value_json." k " is not defined else ('ON' if value_json." k " else 'OFF') }}"
static const Ent ENTS[]={
 {"brew_boiler",NULL,"sensor","Brew boiler","state",V_("brew_boiler_c"),"temperature","°C","measurement",NULL,0,0,1},
 {"group",NULL,"sensor","Group head","state",V_("group_c"),"temperature","°C","measurement",NULL,0,0,1},
 {"steam_boiler",NULL,"sensor","Steam boiler","state",V_("steam_boiler_c"),"temperature","°C","measurement",NULL,0,0,1},
 {"milk",NULL,"sensor","Milk temperature","state",V_("milk_c"),"temperature","°C","measurement",NULL,0,0,1},
 {"activity",NULL,"sensor","Activity","state",V_("activity"),"enum",NULL,NULL,"\"options\":" ACT_OPTS,0,0,-1},
 {"brew_ready",NULL,"binary_sensor","Brew ready","state",B_("brew_ready"),NULL,NULL,NULL,NULL,0,0,-1},
 {"steam_ready",NULL,"binary_sensor","Steam ready","state",B_("steam_ready"),NULL,NULL,NULL,NULL,0,0,-1},
 {"water_low",NULL,"binary_sensor","Water low","state",B_("water_low"),"problem",NULL,NULL,NULL,0,0,-1},
 {"fault",NULL,"binary_sensor","Fault","state",B_("faults"),"problem",NULL,NULL,NULL,0,0,-1},
 {"faults",NULL,"sensor","Faults","state","{{ none if value_json.faults is not defined else (value_json.faults | join(', ') or 'none') }}",NULL,NULL,NULL,"\"icon\":\"mdi:alert-circle-outline\"",0,0,-1},
 {"mains_v",NULL,"sensor","Mains voltage","state",V_("mains_v"),"voltage","V","measurement",NULL,1,0,0},
 {"mains_hz",NULL,"sensor","Mains frequency","state",V_("mains_hz"),"frequency","Hz","measurement",NULL,1,0,0},
 {"controller_fw",NULL,"sensor","Controller firmware","info",V_("controller_fw"),NULL,NULL,NULL,"\"icon\":\"mdi:chip\"",1,0,-1},
 {"last_shot",NULL,"sensor","Last shot","shot","{{ value_json.start_utc if value_json.clock_ok | default(false) and value_json.start_utc is defined else none }}","timestamp",NULL,NULL,"@ATTR",0,0,-1},
 {"shot_yield",NULL,"sensor","Last shot yield","shot",V_("settled_yield_g"),"weight","g","measurement",NULL,0,0,1},
 {"shot_time",NULL,"sensor","Last shot time","shot",V_("duration_estimate_s"),"duration","s","measurement",NULL,0,0,1},
 {"shot_dose",NULL,"sensor","Last shot dose","shot",V_("dose_g"),"weight","g","measurement",NULL,0,0,1},
 {"shot_ratio",NULL,"sensor","Last shot ratio","shot",V_("ratio"),NULL,NULL,"measurement","\"icon\":\"mdi:scale-balance\"",0,0,2},
 {"shots_total",NULL,"sensor","Shots","maintenance",V_("shots_total"),NULL,NULL,"total_increasing","\"icon\":\"mdi:coffee\"",0,0,0},
 {"grinds_total",NULL,"sensor","Grinds","maintenance",V_("grinds_total"),NULL,NULL,"total_increasing","\"icon\":\"mdi:grain\"",0,0,0},
 {"ground_total",NULL,"sensor","Coffee ground","maintenance",V_("ground_g_total"),"weight","g","total_increasing",NULL,0,0,1},
 {"hot_water_total",NULL,"sensor","Hot water","maintenance",V_("hot_water_g_total"),"weight","g","total_increasing",NULL,0,0,1},
 {"steam_time_total",NULL,"sensor","Steam time","maintenance",V_("steam_s_total"),"duration","s","total_increasing",NULL,0,0,0},
 {"pump_time_total",NULL,"sensor","Pump time","maintenance",V_("pump_s_total"),"duration","s","total_increasing",NULL,0,0,0},
 {"machine_event","event","event","Machine event","event",NULL,NULL,NULL,NULL,"\"event_types\":" EV_TYPES,0,0,-1},
 {"live_weight",NULL,"sensor","Live cup weight","live",V_("brew_weight_g"),"weight","g","measurement",NULL,0,1,1},
 {"live_flow",NULL,"sensor","Live cup flow","live",V_("cup_flow_gs"),NULL,"g/s","measurement","\"icon\":\"mdi:water\"",0,1,2},
 {"power",NULL,"sensor","Machine power","live",V_("power_w"),"power","W","measurement",NULL,1,1,1},
 {"pump_raw",NULL,"sensor","Pump (raw)","live",V_("pump_raw"),NULL,NULL,"measurement",NULL,1,1,0},
 {"flow_raw",NULL,"sensor","Flow (raw)","live",V_("flow_raw"),NULL,NULL,"measurement",NULL,1,1,0},
};
static void topic_of(char*o,size_t n,const char*sub){ snprintf(o,n,"%s/%s/%s",cf.base,cf.id,sub); }
/* JSON-escape a template (only " and \ occur) */
static int jesc(char*o,size_t n,const char*s){ size_t k=0; for(;*s&&k+2<n;s++){ if(*s=='"'||*s=='\\') o[k++]='\\'; o[k++]=*s; } o[k]=0; return (int)k; }
static int discovery_build(char*o,size_t n){
    char av[120], t[120], tp[300]; size_t k=0;
    topic_of(av,sizeof av,"availability");
#define AP(...) do{ int w_=snprintf(o+k,n-k,__VA_ARGS__); if(w_<0||(size_t)w_>=n-k) return -1; k+=(size_t)w_; }while(0)
    AP("{\"device\":{\"identifiers\":[\"merakiplus_%s\"],\"name\":\"Meraki\",\"manufacturer\":\"MerakiTech\",\"model\":\"Meraki with Meraki+\"",cf.id);
    if(info_ui[0]) AP(",\"sw_version\":\"%s\"",info_ui);
    if(info_fw[0]) AP(",\"hw_version\":\"controller %s\"",info_fw);
    AP("},\"origin\":{\"name\":\"merakiplus_mqtt\",\"sw_version\":\"" MQ_VERSION "\",\"support_url\":\"https://github.com/thomasgrastein/merakitech-plus\"}");
    AP(",\"availability_topic\":\"%s\",\"payload_available\":\"online\",\"payload_not_available\":\"offline\",\"components\":{",av);
    for(size_t i=0;i<sizeof ENTS/sizeof ENTS[0];i++){ const Ent*e=&ENTS[i];
        topic_of(t,sizeof t,e->topic);
        AP("%s\"%s\":{\"platform\":\"%s\",\"name\":\"%s\",\"unique_id\":\"merakiplus_%s_%s\",\"state_topic\":\"%s\"",i?",":"",e->key,e->platform,e->name,cf.id,e->uid?e->uid:e->key,t);
        if(e->tpl){ jesc(tp,sizeof tp,e->tpl); AP(",\"value_template\":\"%s\"",tp); }
        if(e->dev_class) AP(",\"device_class\":\"%s\"",e->dev_class);
        if(e->unit) AP(",\"unit_of_measurement\":\"%s\"",e->unit);
        if(e->state_class) AP(",\"state_class\":\"%s\"",e->state_class);
        if(e->prec>=0) AP(",\"suggested_display_precision\":%d",e->prec);
        if(e->diag) AP(",\"entity_category\":\"diagnostic\"");
        if(e->off) AP(",\"enabled_by_default\":false");
        if(e->extra){ if(!strcmp(e->extra,"@ATTR")) AP(",\"json_attributes_topic\":\"%s\"",t); else AP(",%s",e->extra); }
        AP("}");
    }
    AP("}}");
#undef AP
    return (int)k;
}

/* ---------------- connection ---------------- */
static int sock=-1, connected=0;
static int64_t t_next_try=0, t_last_tx=0, t_ping=0, backoff=BACKOFF0_MS;
static uint16_t pid_next=1;
static uint8_t rxb[256]; static int rxn=0;
/* the retained slots: latest value wins; republished on every connect */
static char s_info[2048]; static int n_info=0;
static char s_state[3072]; static int n_state=0;
static char s_shot[4096]; static int n_shot=0;
static char s_full[LINE_MAX_B]; static int n_full=0;
static char s_recipe[1024]; static int n_recipe=0;
static char s_maint[1024]; static int n_maint=0;
static struct { const char*topic; char*b; int cap, qos, *n, dirty; } SLOT[]={
    {"info",s_info,sizeof s_info,1,&n_info,0},{"state",s_state,sizeof s_state,0,&n_state,0},{"recipe",s_recipe,sizeof s_recipe,1,&n_recipe,0},
    {"maintenance",s_maint,sizeof s_maint,1,&n_maint,0},{"shot",s_shot,sizeof s_shot,1,&n_shot,0},{"shot/full",s_full,sizeof s_full,1,&n_full,0}};
/* the closing live record (no samples, so no t_s): retained, and sent again on every connect while it is the latest one. A value cut off by an
 * outage would stay in Home Assistant, also when that subscribes after us */
static char s_lend[256]; static int n_lend=0;
#define NSLOT ((int)(sizeof SLOT/sizeof SLOT[0]))
static struct { char d[EV_MAX_B]; int n; uint16_t pid; int sent; } evq[EV_RING]; static int ev_h=0, ev_n=0;

static uint16_t next_pid(void){ uint16_t p=pid_next++; if(!pid_next) pid_next=1; return p; }
static void drop_conn(const char*why,int64_t now){
    if(sock>=0){ close(sock); sock=-1; }
    if(connected) lg("disconnected: %s",why);
    connected=0; rxn=0;
    for(int i=0;i<ev_n;i++) evq[(ev_h+i)%EV_RING].sent=0;              /* unacknowledged events go out again (DUP) */
    int64_t j=backoff/4; uint32_t r=(uint32_t)(now*2654435761u);
    t_next_try=now+backoff-j+(int64_t)(r%(uint32_t)(2*j+1)); backoff=backoff*2>BACKOFF_MAX_MS?BACKOFF_MAX_MS:backoff*2;
    if(st.state==ST_CONNECTED||st.state==ST_CONNECTING) set_state(ST_WAITING,why,now);
}
static int send_all(const uint8_t*b,int n,int64_t now){
    int o=0; while(o<n){ ssize_t w=send(sock,b+o,(size_t)(n-o),MSG_NOSIGNAL); if(w<=0){ if(w<0&&errno==EINTR) continue; drop_conn("send failed",now); return 0; } o+=(int)w; }
    t_last_tx=now; return 1;
}
static int publish(const char*sub_or_topic,int full_topic,const char*pl,int pn,int qos,int retain,int dup,uint16_t pid,int64_t now){
    char t[160]; if(full_topic) snprintf(t,sizeof t,"%s",sub_or_topic); else topic_of(t,sizeof t,sub_or_topic);
    int k=build_publish(txb,(int)sizeof txb,t,pl,pn,qos,retain,dup,pid); if(k<0){ st.n_drop++; return 0; }
    if(!send_all(txb,k,now)) return 0;
    st.n_pub++; st.last_pub_ms=now; return 1;
}
static int publish_live(const char*pl,int pn,int64_t now){ int e=n_lend>0; return publish("live",0,pl,pn,e,e,0,e?next_pid():0,now); }
static int publish_discovery(int64_t now){
    if(!cf.discovery) return 1;
    static char d[16384]; int n=discovery_build(d,sizeof d); if(n<0){ lg("discovery document too large"); return 1; }
    char t[160]; snprintf(t,sizeof t,"%s/device/merakiplus_%s/config",cf.prefix,cf.id);
    return publish(t,1,d,n,1,1,0,next_pid(),now);
}
static void flush_pending(int64_t now){
    if(!connected) return;
    for(int k=0;k<NSLOT;k++) if(SLOT[k].dirty&&*SLOT[k].n){          /* the retained records go before the events, so shot_finished finds its shot */
        SLOT[k].dirty=0; if(!publish(SLOT[k].topic,0,SLOT[k].b,*SLOT[k].n,SLOT[k].qos,1,0,SLOT[k].qos?next_pid():0,now)) return;
        if(!k&&!publish_discovery(now)) return; }                    /* with info: its sw / hw versions are in the document */
    for(int i=0;i<ev_n&&connected;i++){ int k=(ev_h+i)%EV_RING;
        if(evq[k].sent) continue;
        int dup=evq[k].pid!=0; if(!evq[k].pid) evq[k].pid=next_pid();
        if(!publish("event",0,evq[k].d,evq[k].n,1,0,dup,evq[k].pid,now)) return;
        evq[k].sent=1; }
}
static void on_puback(uint16_t pid){
    for(int i=0;i<ev_n;i++){ int k=(ev_h+i)%EV_RING; if(evq[k].sent&&evq[k].pid==pid){
        /* remove k: shift the later ones down (the ring is small) */
        for(int j=i;j<ev_n-1;j++){ int a=(ev_h+j)%EV_RING, b=(ev_h+j+1)%EV_RING; evq[a]=evq[b]; }
        ev_n--; return; } }
}
static int resolve_and_check(struct sockaddr_storage*ss,socklen_t*sl,int64_t now){
    struct addrinfo hints, *res=NULL; memset(&hints,0,sizeof hints); hints.ai_socktype=SOCK_STREAM; hints.ai_family=AF_UNSPEC;
    char port[8]; snprintf(port,sizeof port,"%d",cf.port);
    int r=getaddrinfo(cf.host,port,&hints,&res);
    if(r!=0||!res){ set_state(ST_WAITING,"dns",now); lg("cannot resolve the broker name (%s)",gai_strerror(r)); return 0; }
    int ok=0, seen=0;
    for(struct addrinfo*a=res;a;a=a->ai_next){ seen=1; if(addr_local(a->ai_addr)&&a->ai_addrlen<=sizeof *ss){ memcpy(ss,a->ai_addr,a->ai_addrlen); *sl=a->ai_addrlen; ok=1; break; } }
    freeaddrinfo(res);
    if(!ok&&seen){ set_state(ST_NOTLOCAL,"not_local",now); lg("refused: the broker address is not on the local network (private/link-local/unique-local only)"); }
    return ok;
}
static void try_connect(int64_t now){
    struct sockaddr_storage ss; socklen_t sl=0;
    if(!resolve_and_check(&ss,&sl,now)){
        if(st.state==ST_NOTLOCAL){ t_next_try=now+BACKOFF_MAX_MS; return; }   /* re-checked every minute (DNS may change); never connects */
        drop_conn("dns",now); return; }
    set_state(ST_CONNECTING,NULL,now);
    sock=socket(ss.ss_family,SOCK_STREAM,0); if(sock<0){ drop_conn("socket",now); return; }
    fcntl(sock,F_SETFD,FD_CLOEXEC);
    int fl=fcntl(sock,F_GETFL,0); fcntl(sock,F_SETFL,fl|O_NONBLOCK);
    int r=connect(sock,(struct sockaddr*)&ss,sl);
    if(r<0&&errno!=EINPROGRESS){ drop_conn("connect refused",now); return; }
    struct pollfd p={sock,POLLOUT,0}; if(r<0){ if(poll(&p,1,CONN_TMO_MS)<=0){ drop_conn("connect timeout",now); return; }
        int e=0; socklen_t el=sizeof e; getsockopt(sock,SOL_SOCKET,SO_ERROR,&e,&el); if(e){ drop_conn("connect refused",now); return; } }
    fcntl(sock,F_SETFL,fl);                                              /* blocking, with timeouts */
    struct timeval tv={5,0}; setsockopt(sock,SOL_SOCKET,SO_SNDTIMEO,&tv,sizeof tv); setsockopt(sock,SOL_SOCKET,SO_RCVTIMEO,&tv,sizeof tv);
#ifdef SO_NOSIGPIPE
    { int one=1; setsockopt(sock,SOL_SOCKET,SO_NOSIGPIPE,&one,sizeof one); }
#endif
    char cid[40], will[160]; snprintf(cid,sizeof cid,"merakiplus-%s",cf.id); topic_of(will,sizeof will,"availability");
    int k=build_connect(txb,cid,will,"offline",cf.user,cf.pass,KEEPALIVE_S);
    if(k<0||!send_all(txb,k,now)){ memset(txb,0,sizeof txb); return; }
    memset(txb,0,(size_t)k);                                             /* the password does not linger in the send buffer */
    uint8_t ca[4]; int got=0; int64_t dl=now+CONN_TMO_MS;
    while(got<4){ struct pollfd q={sock,POLLIN,0}; int left=(int)(dl-mono_ms()); if(left<=0||poll(&q,1,left)<=0){ drop_conn("no CONNACK",now); return; }
        ssize_t n=recv(sock,ca+got,(size_t)(4-got),0); if(n<=0){ drop_conn("closed before CONNACK",now); return; } got+=(int)n; }
    if(ca[0]!=P_CONNACK||ca[1]!=2){ drop_conn("not a CONNACK",now); return; }
    if(ca[3]!=0){ static const char*const RC[]={"","protocol","client id","server unavailable","bad user or password","not authorized"};
        lg("broker refused the connection: %s",ca[3]<6?RC[ca[3]]:"?"); if(sock>=0){ close(sock); sock=-1; }
        connected=0; t_next_try=now+BACKOFF_MAX_MS; set_state(ST_AUTH,ca[3]==4||ca[3]==5?"auth":"refused",now); return; }
    connected=1; backoff=BACKOFF0_MS; t_ping=0; rxn=0;
    { static long n_conn=0; if(n_conn++) st.n_reconn++; }
    lg("connected to the broker (port %d)",cf.port);
    set_state(ST_CONNECTED,NULL,now);
    if(!publish("availability",0,"online",6,1,1,0,next_pid(),now)) return;
    for(int k=0;k<NSLOT;k++) SLOT[k].dirty=1;
    if(!n_info&&!publish_discovery(now)) return;                       /* with info, discovery follows info (sw/hw versions) */
    flush_pending(now);
    if(connected&&n_lend) publish_live(s_lend,n_lend,now);
}
/* incoming bytes from the broker: CONNACK (only during connect), PUBACK, PINGRESP. ANYTHING else ends the connection. */
static void on_rx(int64_t now){
    ssize_t n=recv(sock,rxb+rxn,sizeof rxb-(size_t)rxn,MSG_DONTWAIT);
    if(n==0){ drop_conn("broker closed the connection",now); return; }
    if(n<0){ if(errno!=EAGAIN&&errno!=EWOULDBLOCK&&errno!=EINTR) drop_conn("recv",now); return; }
    rxn+=(int)n;
    while(rxn>=2){
        uint8_t t=rxb[0]&0xF0; int len=rxb[1];
        if(t==P_PUBLISH){ lg("the broker sent a PUBLISH — this client accepts no messages; disconnecting"); drop_conn("unexpected packet",now); return; }
        if(rxb[1]&0x80||len>2){ lg("unexpected packet from the broker (type %u, length %d) — disconnecting",t>>4,len); drop_conn("unexpected packet",now); return; }
        if(t==P_PUBACK&&len==2&&rxb[0]==P_PUBACK){ if(rxn<4) return; on_puback((uint16_t)((rxb[2]<<8)|rxb[3])); }
        else if(t==P_PINGRESP&&len==0&&rxb[0]==P_PINGRESP){ t_ping=0; }
        else { lg("unexpected packet from the broker (type %u) — disconnecting",t>>4); drop_conn("unexpected packet",now); return; }
        int used=2+len; memmove(rxb,rxb+used,(size_t)(rxn-used)); rxn-=used;
    }
}

/* ---------------- the feed (stdin): "<channel>\t<json>\n" ---------------- */
static char lb[LINE_MAX_B+1]; static int ln=0, skipping=0;
static void on_line(char*l,int n,int64_t now){
    char*tab=memchr(l,'\t',(size_t)n); if(!tab){ st.n_drop++; return; }
    *tab=0; const char*ch=l; char*pl=tab+1; int pn=n-(int)(pl-l);
    if(pn<2||pl[0]!='{'||pl[pn-1]!='}'){ st.n_drop++; return; }
    for(int k=0;k<NSLOT;k++) if(!strcmp(ch,SLOT[k].topic)){
        if(pn>=SLOT[k].cap){ st.n_drop++; return; }
        memcpy(SLOT[k].b,pl,(size_t)pn); SLOT[k].b[pn]=0; *SLOT[k].n=pn; SLOT[k].dirty=1;
        if(!k){ json_pick(s_info,"ui_version",info_ui,sizeof info_ui); json_pick(s_info,"controller_fw",info_fw,sizeof info_fw); }
        return; }
    if(!strcmp(ch,"live")){
        n_lend=0; if(cf.live&&pn<(int)sizeof s_lend){ memcpy(s_lend,pl,(size_t)pn); s_lend[pn]=0; if(!strstr(s_lend,"\"t_s\":")) n_lend=pn; }
        if(connected&&cf.live) publish_live(pl,pn,now); else st.n_drop++; }
    else if(!strcmp(ch,"event")){
        if(pn>=EV_MAX_B){ st.n_drop++; return; }
        if(ev_n==EV_RING){ ev_h=(ev_h+1)%EV_RING; ev_n--; st.n_drop++; }   /* full: the oldest goes */
        int k=(ev_h+ev_n)%EV_RING; memcpy(evq[k].d,pl,(size_t)pn); evq[k].n=pn; evq[k].pid=0; evq[k].sent=0; ev_n++; }
    else st.n_drop++;                                                    /* unknown channel: ignored (newer UI) */
}
static int on_stdin(int64_t now){
    ssize_t n=read(0,lb+ln,(size_t)(LINE_MAX_B-ln));
    if(n==0) return 0;
    if(n<0) return errno==EINTR||errno==EAGAIN;
    ln+=(int)n; int s=0;
    for(int i=0;i<ln;i++) if(lb[i]=='\n'){ if(!skipping) on_line(lb+s,i-s,now); skipping=0; s=i+1; }
    if(s){ memmove(lb,lb+s,(size_t)(ln-s)); ln-=s; }
    if(ln>=LINE_MAX_B){ ln=0; skipping=1; st.n_drop++; }               /* an over-long line is dropped as a whole */
    return 1;
}

/* ---------------- the set-up on the display (SYSTEM > MQTT > SET UP): one search, one login test ----------------
 * Both write one small result file for the UI and exit. Neither publishes anything. */
#define FIND_MS 3000
#define FIND_MORE_MS 1200
#define FIND_MAX 4
#define KNOCK_MS 2500
static int def_port=1883;
enum { KN_OK=0, KN_AUTH, KN_REFUSED, KN_TIMEOUT, KN_NOTMQTT, KN_BROKER, KN_NOTLOCAL, KN_CONFIG };
static const char*const KN_KEY[]={"ok","auth","refused","timeout","not_mqtt","broker_error","not_local","config"};
/* one CONNECT, its CONNACK, one DISCONNECT. No will, no publish; an own client id, so a running session is not thrown off the broker */
static int knock(const struct sockaddr*sa,socklen_t sl,const char*cid,const char*user,const char*pass){
    if(!addr_local(sa)) return KN_NOTLOCAL;
    int s=socket(sa->sa_family,SOCK_STREAM,0); if(s<0) return KN_TIMEOUT;
    fcntl(s,F_SETFL,O_NONBLOCK); int res=KN_TIMEOUT; int64_t dl=mono_ms()+KNOCK_MS;
#ifdef SO_NOSIGPIPE
    { int one=1; setsockopt(s,SOL_SOCKET,SO_NOSIGPIPE,&one,sizeof one); }
#endif
    int r=connect(s,sa,sl), e=r<0?errno:0; struct pollfd p={s,POLLOUT,0};
    if(e==EINPROGRESS){ socklen_t el=sizeof e; if(poll(&p,1,KNOCK_MS)<=0) goto out; getsockopt(s,SOL_SOCKET,SO_ERROR,&e,&el); }
    if(e){ res=e==ECONNREFUSED?KN_REFUSED:KN_TIMEOUT; goto out; }
    { uint8_t b[320]; int k=build_connect(b,cid,NULL,NULL,user,pass,KEEPALIVE_S); ssize_t w=k>0?send(s,b,(size_t)k,MSG_NOSIGNAL):-1; memset(b,0,sizeof b); res=KN_NOTMQTT; if(w!=k) goto out; }
    { uint8_t a[4]; int got=0; p.events=POLLIN;
      while(got<4){ int left=(int)(dl-mono_ms()); if(left<=0||poll(&p,1,left)<=0) goto out; ssize_t n=recv(s,a+got,(size_t)(4-got),0); if(n<=0) goto out; got+=(int)n; }
      if(a[0]!=P_CONNACK||a[1]!=2) goto out;
      res=a[3]==0?KN_OK:(a[3]==4||a[3]==5?KN_AUTH:KN_BROKER);
      if(!a[3]){ uint8_t d[2]; int k=mq_out(d,P_DISCONNECT,0); if(k>0&&send(s,d,(size_t)k,MSG_NOSIGNAL)<0){} } }
out: close(s); return res;
}
static int result_write(const char*path,const char*b,int n){
    char tmp[270]; snprintf(tmp,sizeof tmp,"%s.tmp",path); int fd=open(tmp,O_WRONLY|O_CREAT|O_TRUNC,0600); if(fd<0) return 0;
    int w=(int)write(fd,b,(size_t)n); close(fd); if(w!=n||rename(tmp,path)!=0){ unlink(tmp); return 0; } return 1;
}
/* a DNS name at i, lower-cased labels joined by '.', the first label also raw in lab; returns the offset after it, -1 = malformed */
static int dns_name(const uint8_t*m,int n,int i,char*o,size_t on,char*lab,size_t ln){
    int end=-1, hops=0; size_t k=0; o[0]=0; if(lab) lab[0]=0;
    for(;;){
        if(i<0||i>=n) return -1; int l=m[i];
        if((l&0xC0)==0xC0){ if(i+1>=n||++hops>8) return -1; if(end<0) end=i+2; i=((l&0x3F)<<8)|m[i+1]; continue; }
        if(l&0xC0) return -1;
        i++; if(!l) return end<0?i:end;
        if(i+l>n||k+(size_t)l+2>on) return -1;
        if(lab&&!k){ size_t c=(size_t)l<ln-1?(size_t)l:ln-1; memcpy(lab,m+i,c); lab[c]=0; }
        if(k) o[k++]='.';
        for(int j=0;j<l;j++){ char c=(char)m[i+j]; o[k++]=c>='A'&&c<='Z'?(char)(c+32):c; } o[k]=0; i+=l;
    }
}
static const char*const SVC[]={"_mqtt._tcp.local","_home-assistant._tcp.local"};
typedef struct { uint32_t ip; int port, ha; char name[64]; } Found;
/* one answer: what it names, at an address in our own subnet (the sender's own if the answer lists it, or lists none). A broker's port is
 * the announced one; Home Assistant announces its web page, so there it is the usual MQTT port. Returns the number of entries in f */
static int find_parse(const uint8_t*m,int n,uint32_t from,uint32_t self,uint32_t mask,Found*f){
    if(n<12||!(m[2]&0x80)||(m[3]&0x0F)) return 0;
    int qd=(m[4]<<8)|m[5], rr=((m[6]<<8)|m[7])+((m[8]<<8)|m[9])+((m[10]<<8)|m[11]), i=12, c=0, seen=0; uint32_t ip=0; char nm[300], full[FIND_MAX][300];
    if(qd>4||rr>64) return 0;
    while(qd--){ if((i=dns_name(m,n,i,nm,sizeof nm,NULL,0))<0||i+4>n) return 0; i+=4; }
    while(rr--){
        if((i=dns_name(m,n,i,nm,sizeof nm,NULL,0))<0||i+10>n) return 0;
        int ty=(m[i]<<8)|m[i+1], rl=(m[i+8]<<8)|m[i+9]; i+=10; if(i+rl>n) return 0;
        if(ty==12) for(int k=0;k<2&&c<FIND_MAX;k++){ size_t sl=strlen(SVC[k]), tl; if(strcmp(nm,SVC[k])) continue;
            if(dns_name(m,n,i,full[c],sizeof full[c],f[c].name,sizeof f[c].name)>0&&(tl=strlen(full[c]))>sl+1&&!strcmp(full[c]+tl-sl,SVC[k])&&f[c].name[0]){ f[c].port=def_port; f[c].ha=k; c++; }
            break; }
        if(ty==33&&rl>=7) for(int k=0;k<c;k++) if(!f[k].ha&&!strcmp(nm,full[k])){ int po=(m[i+4]<<8)|m[i+5]; if(po) f[k].port=po; }
        if(ty==1&&rl==4){ uint32_t a=((uint32_t)m[i]<<24)|((uint32_t)m[i+1]<<16)|((uint32_t)m[i+2]<<8)|m[i+3]; seen=1;
            if(v4_local(a)&&(a&mask)==(self&mask)&&(!ip||a==from)) ip=a; }
        i+=rl;
    }
    if(!seen&&v4_local(from)&&(from&mask)==(self&mask)) ip=from;
    if(!ip) return 0;
    for(int k=0;k<c;k++) f[k].ip=ip;
    return c;
}
/* the same address and port is one result; Home Assistant's name wins, it is the one the owner gave */
static int find_add(Found*f,int n,const Found*x){
    for(int k=0;k<n;k++) if(f[k].ip==x->ip&&f[k].port==x->port){ if(x->ha&&!f[k].ha){ f[k].ha=1; memcpy(f[k].name,x->name,sizeof f[k].name); } return n; }
    if(n<FIND_MAX) f[n++]=*x;
    return n;
}
static int if_addr(int s,const char*ifn,uint32_t*self,uint32_t*mask){
    struct ifreq rq; struct sockaddr_in a; memset(&rq,0,sizeof rq); snprintf(rq.ifr_name,sizeof rq.ifr_name,"%s",ifn); *self=*mask=0;
    if(ioctl(s,SIOCGIFADDR,&rq)!=0) return 0;
    memcpy(&a,&rq.ifr_addr,sizeof a); *self=ntohl(a.sin_addr.s_addr);
    if(ioctl(s,SIOCGIFNETMASK,&rq)!=0) return 0;
    memcpy(&a,&rq.ifr_addr,sizeof a); *mask=ntohl(a.sin_addr.s_addr); return *self&&*mask;
}
static int knock_at(uint32_t ip,int port){
    struct sockaddr_in a; memset(&a,0,sizeof a); a.sin_family=AF_INET; a.sin_port=htons((uint16_t)port); a.sin_addr.s_addr=htonl(ip);
    return knock((struct sockaddr*)&a,sizeof a,"merakiplus-setup",NULL,NULL);
}
/* result: "find1 <own address/prefix, or -> <n>\n", then per result "<address> <port> <knock> <ha|-> <name in hex>\n" */
static int found_write(const char*out,uint32_t self,uint32_t mask,const Found*f,const int*kn,int n){
    char b[1024]; int pl=0; for(uint32_t v=mask;v&0x80000000u;v<<=1) pl++;
    if(!self) return result_write(out,b,snprintf(b,sizeof b,"find1 - 0\n"))?0:3;
    int o=snprintf(b,sizeof b,"find1 %u.%u.%u.%u/%d %d\n",self>>24,(self>>16)&255,(self>>8)&255,self&255,pl,n);
    for(int i=0;i<n;i++){ o+=snprintf(b+o,sizeof b-(size_t)o,"%u.%u.%u.%u %d %s %s ",f[i].ip>>24,(f[i].ip>>16)&255,(f[i].ip>>8)&255,f[i].ip&255,f[i].port,KN_KEY[kn[i]],f[i].ha?"ha":"-");
        for(const unsigned char*c=(const unsigned char*)f[i].name;*c;c++) o+=snprintf(b+o,sizeof b-(size_t)o,"%02x",*c);
        b[o++]='\n'; }
    return result_write(out,b,o)?0:3;
}
static int cmd_find(const char*ifn,const char*out){
    int s=socket(AF_INET,SOCK_DGRAM,0); if(s<0) return 3;
    uint32_t self,mask; if(!if_addr(s,ifn,&self,&mask)){ close(s); return found_write(out,0,0,NULL,NULL,0); }
    struct in_addr ia; ia.s_addr=htonl(self); setsockopt(s,IPPROTO_IP,IP_MULTICAST_IF,&ia,sizeof ia);
    struct sockaddr_in g; memset(&g,0,sizeof g); g.sin_family=AF_INET; g.sin_port=htons(5353); g.sin_addr.s_addr=htonl(0xE00000FB);
#ifdef MQTT_TESTNET                                                      /* sim/: a responder on this computer instead of the mDNS group; never in a device build */
    { const char*t=getenv("MERAKIPLUS_TEST_PORT"); if(t) def_port=atoi(t); t=getenv("MERAKIPLUS_TEST_MDNS"); if(t){ g.sin_port=htons((uint16_t)atoi(t)); g.sin_addr.s_addr=htonl(0x7F000001); } }
#endif
    uint8_t q[2][64]; int ql[2];                                         /* two packets of one question: every responder answers that */
    for(int j=0;j<2;j++){ int k=12; memset(q[j],0,sizeof q[j]); q[j][5]=1;
        for(const char*l=SVC[j];*l;){ const char*d=strchr(l,'.'); int n=d?(int)(d-l):(int)strlen(l); q[j][k++]=(uint8_t)n; memcpy(q[j]+k,l,(size_t)n); k+=n; l+=n+(d?1:0); }
        q[j][k+2]=12; q[j][k+4]=1; ql[j]=k+5; }                          /* the root label, PTR, IN */
    static const int AT[]={0,600,1500}; Found f[FIND_MAX], x[FIND_MAX]; int n=0, sent=0, end=FIND_MS, kn[FIND_MAX]; int64_t t0=mono_ms();
    for(;;){
        int el=(int)(mono_ms()-t0); if(el>=end) break;
        if(sent<3&&el>=AT[sent]){ for(int j=0;j<2;j++) if(sendto(s,q[j],(size_t)ql[j],0,(struct sockaddr*)&g,sizeof g)<0) lg("search: cannot send (%s)",strerror(errno)); sent++; continue; }
        struct pollfd p={s,POLLIN,0}; if(poll(&p,1,(sent<3&&AT[sent]<end?AT[sent]:end)-el)<=0) continue;
        uint8_t m[1500]; struct sockaddr_in fr; socklen_t fl=sizeof fr; ssize_t r=recvfrom(s,m,sizeof m,0,(struct sockaddr*)&fr,&fl);
        int c=r>0?find_parse(m,(int)r,ntohl(fr.sin_addr.s_addr),self,mask,x):0;
        if(c&&!n) end=el+FIND_MORE_MS<FIND_MS?el+FIND_MORE_MS:FIND_MS;    /* the others answer within the same second */
        for(int k=0;k<c;k++) n=find_add(f,n,&x[k]);
    }
    close(s); int o=0;
    for(int i=0;i<n;i++){ int r=knock_at(f[i].ip,f[i].port); if(r!=KN_OK&&r!=KN_AUTH&&!f[i].ha) continue; f[o]=f[i]; kn[o++]=r; }   /* announced, but no broker: only Home Assistant is worth showing */
    return found_write(out,self,mask,f,kn,o);
}
/* result: "try1 <knock>\n" */
static int cmd_try(const char*out){
    int res=KN_CONFIG; char b[40], cid[40], port[8];
    if(conf_read(0)){ struct addrinfo h,*r=NULL; memset(&h,0,sizeof h); h.ai_socktype=SOCK_STREAM; snprintf(port,sizeof port,"%d",cf.port); snprintf(cid,sizeof cid,"merakiplus-%s-try",cf.id);
        res=KN_TIMEOUT; if(getaddrinfo(cf.host,port,&h,&r)==0&&r) res=knock(r->ai_addr,r->ai_addrlen,cid,cf.user,cf.pass); if(r) freeaddrinfo(r); }
    memset(&cf,0,sizeof cf); int n=snprintf(b,sizeof b,"try1 %s\n",KN_KEY[res]); return result_write(out,b,n)?0:3;
}

static void shutdown_clean(int64_t now){
    if(connected){
        flush_pending(now);
        if(connected) publish("availability",0,"offline",7,1,1,0,next_pid(),now);
        if(connected){ uint8_t d[2]; int k=mq_out(d,P_DISCONNECT,0); if(k>0) send_all(d,k,now); }
    }
    if(sock>=0) close(sock);
    sock=-1; connected=0; set_state(ST_STOPPED,NULL,now); lg("stopped (feed closed)");
}

#ifndef MQTT_SELFTEST
int main(int argc,char**argv){
    if(argc>=3&&!strcmp(argv[1],"--discovery")){
        if(!conf_load(argv[2])){ fprintf(stderr,"merakiplus_mqtt: %s: %s\n",argv[2],conf_err); return 2; }
        if(argc>=4){ json_pick(argv[3],"ui_version",info_ui,sizeof info_ui); json_pick(argv[3],"controller_fw",info_fw,sizeof info_fw); }
        static char d[16384]; int n=discovery_build(d,sizeof d); if(n<0) return 3;
        printf("%s/device/merakiplus_%s/config\n%s\n",cf.prefix,cf.id,d); return 0;
    }
    if(argc==4&&!strcmp(argv[1],"--find")){ signal(SIGPIPE,SIG_IGN); return cmd_find(argv[2],argv[3]); }
    if(argc==3&&!strcmp(argv[1],"--try")){ signal(SIGPIPE,SIG_IGN); return cmd_try(argv[2]); }
    if(argc<3){ fprintf(stderr,"usage: merakiplus_mqtt <mqtt.conf> <status-file> [<log-file>]   (stdin = the Meraki+ feed)\n"); return 2; }
    signal(SIGPIPE,SIG_IGN);
    snprintf(status_path,sizeof status_path,"%s",argv[2]);
    if(argc>=4) snprintf(log_path,sizeof log_path,"%s",argv[3]);
    int64_t now=mono_ms();
    if(!conf_load(argv[1])){ set_state(ST_CONFIG,conf_err,now); lg("not started: %s",conf_err); status_write(now);
        while(read(0,lb,sizeof lb)>0){} return 3; }                       /* drain the feed until the UI closes it */
    lg("started (broker port %d, discovery %d, live %d)",cf.port,cf.discovery,cf.live);
    status_write(now);
    int in_open=1;
    while(in_open){
        now=mono_ms();
        if(!connected&&sock<0&&now>=t_next_try) try_connect(now);
        now=mono_ms();
        if(connected){
            flush_pending(now);
            if(connected&&now-t_last_tx>=(KEEPALIVE_S*1000*3)/4&&!t_ping){ uint8_t p[2]; int k=mq_out(p,P_PINGREQ,0); if(k>0&&send_all(p,k,now)) t_ping=now; }
            if(connected&&t_ping&&now-t_ping>PING_TMO_MS) drop_conn("no PINGRESP",now);
        }
        if(now-st.t_written>=STATUS_MS||(st.n_pub!=st.n_pub_w&&now-st.t_written>=1000)) status_write(now);   /* RAM-backed /tmp: cheap */
        struct pollfd fds[2]={{0,POLLIN,0},{sock,POLLIN,0}}; int nf=connected?2:1;
        int tmo=1000; if(!connected&&t_next_try>now&&t_next_try-now<tmo) tmo=(int)(t_next_try-now);
        int r=poll(fds,(nfds_t)nf,tmo); now=mono_ms();
        if(r<0&&errno!=EINTR) break;
        if(r>0&&(fds[0].revents&(POLLIN|POLLHUP|POLLERR))){ if(!on_stdin(now)) in_open=0; }
        if(r>0&&nf==2&&connected&&(fds[1].revents&(POLLIN|POLLHUP|POLLERR))) on_rx(now);
    }
    shutdown_clean(mono_ms());
    memset(&cf,0,sizeof cf);
    return 0;
}
#else
/* ---------------- selftest (host): the address rule, the packets, the discovery document ---------------- */
static int nt=0, nf=0;
static void ck(const char*what,int ok){ nt++; if(!ok) nf++; printf("  [%s] %s\n",ok?"PASS":"FAIL",what); }
static int is_local_str(const char*s){
    struct sockaddr_in a4; struct sockaddr_in6 a6; memset(&a4,0,sizeof a4); memset(&a6,0,sizeof a6);
    if(inet_pton(AF_INET,s,&a4.sin_addr)==1){ a4.sin_family=AF_INET; return addr_local((struct sockaddr*)&a4); }
    if(inet_pton(AF_INET6,s,&a6.sin6_addr)==1){ a6.sin6_family=AF_INET6; return addr_local((struct sockaddr*)&a6); }
    return -1;
}
int main(void){
    printf("== merakiplus_mqtt selftest ==\n");
    (void)cmd_find; (void)cmd_try; (void)try_connect; (void)on_rx; (void)on_stdin; (void)shutdown_clean;   /* the network loop is tested against a mock broker (tests/test_mqtt.py) */
    static const char*const LOC[]={"10.0.0.0","10.255.255.255","172.16.0.0","172.31.255.255","192.168.1.50","169.254.3.4","127.0.0.1",
                                   "fd12:3456::1","fc00::1","fe80::1","::1","::ffff:192.168.1.100","::ffff:10.0.0.0"};
    static const char*const REM[]={"8.8.8.8","1.1.1.1","172.15.255.255","172.32.0.1","192.169.0.1","100.64.0.1","0.0.0.0","255.255.255.255",
                                   "2001:4860:4860::8888","2a00:1450::1","::","::ffff:8.8.8.8","::ffff:100.64.0.1","64:ff9b::808:808","fec0::1"};
    int ok=1; for(size_t i=0;i<sizeof LOC/sizeof LOC[0];i++) if(is_local_str(LOC[i])!=1){ ok=0; printf("     not local: %s\n",LOC[i]); }
    ck("private / link-local / unique-local / loopback / v4-mapped private are accepted",ok);
    ok=1; for(size_t i=0;i<sizeof REM/sizeof REM[0];i++) if(is_local_str(REM[i])!=0){ ok=0; printf("     accepted: %s\n",REM[i]); }
    ck("public v4/v6, CGNAT 100.64/10, 0.0.0.0, broadcast, ::, v4-mapped public, NAT64, deprecated site-local are refused",ok);
    uint8_t b[256]; int k=build_connect(b,"merakiplus-ab12","merakiplus/ab12/availability","offline","u","p",30);
    static const uint8_t want[]={0x10,0x48,0,4,'M','Q','T','T',4,0xEE,0,30,0,15,'m','e','r','a','k','i','p','l','u','s','-','a','b','1','2'};
    ck("CONNECT: MQTT 3.1.1, clean session, last will 'offline' (QoS 1, retained), user + password, keep-alive 30 s",
       k==0x48+2&&!memcmp(b,want,sizeof want)&&!memcmp(b+29,"\0\x1cmerakiplus/ab12/availability\0\x07offline\0\x01u\0\x01p",2+28+2+7+3+3));
    k=build_connect(b,"merakiplus-ab12","t","offline","","",30); ck("CONNECT without a user: no user/password flags",k>0&&b[9]==0x2E);
    k=build_publish(b,sizeof b,"a/b","{}",2,1,1,0,0x1234);
    ck("PUBLISH QoS 1 retained = 33 09 00 03 'a/b' 12 34 '{}'",k==11&&!memcmp(b,"\x33\x09\0\x03" "a/b\x12\x34{}",11));
    k=build_publish(b,sizeof b,"a","x",1,0,0,0,0); ck("PUBLISH QoS 0 = 30 04 00 01 'a' 'x'",k==6&&!memcmp(b,"\x30\x04\0\x01" "ax",6));
    ck("a 200-byte remaining length is encoded in two bytes (C8 01)",put_len(b,200)==2&&b[0]==0xC8&&b[1]==1);
    int ref=1; for(int t=0;t<16;t++){ uint8_t ty=(uint8_t)(t<<4); int allow=ty==P_CONNECT||ty==P_PUBLISH||ty==P_PINGREQ||ty==P_DISCONNECT; if((mq_out(b,(uint8_t)(ty|(ty==0x80?2:0)),0)>=0)!=allow) ref=0; }
    ck("mq_out() builds only CONNECT / PUBLISH / PINGREQ / DISCONNECT — SUBSCRIBE (0x82), UNSUBSCRIBE, PUBREC/REL/COMP, PUBACK are refused",ref);
    snprintf(cf.id,sizeof cf.id,"3fa9c2d1"); snprintf(cf.base,sizeof cf.base,"merakiplus"); snprintf(cf.prefix,sizeof cf.prefix,"homeassistant");
    snprintf(info_ui,sizeof info_ui,"6.24"); snprintf(info_fw,sizeof info_fw,"V5.1.4");
    static char d[16384]; int n=discovery_build(d,sizeof d);
    ck("discovery: built, < 14 KB, names the device by the random id only",n>0&&n<14336&&strstr(d,"\"identifiers\":[\"merakiplus_3fa9c2d1\"]")!=NULL);
    ck("discovery: no command topic, no controllable platform (switch/button/number/select/text)",
       !strstr(d,"command_topic")&&!strstr(d,"cmd_t")&&!strstr(d,"\"switch\"")&&!strstr(d,"\"button\"")&&!strstr(d,"\"number\"")&&!strstr(d,"\"select\"")&&!strstr(d,"\"text\""));
    ck("discovery: availability topic + an event entity with shot_finished",strstr(d,"\"availability_topic\":\"merakiplus/3fa9c2d1/availability\"")&&strstr(d,"\"shot_finished\""));
    char o[24]; json_pick("{\"ui_version\":\"6.24<b>{x}\",\"controller_fw\":\"V5.1.4\"}","ui_version",o,sizeof o);
    ck("json_pick keeps only [A-Za-z0-9 ._-] (no quote or markup gets into the discovery document)",!strcmp(o,"6.24bx"));
    { static const uint8_t A[]={0,0,0x84,0,0,0,0,1,0,0,0,1, 15,'_','h','o','m','e','-','a','s','s','i','s','t','a','n','t',4,'_','t','c','p',5,'l','o','c','a','l',0, 0,12,0,1,0,0,0,10,0,8, 5,'H','o','%','s','e',0xC0,12,
                                1,'x',0, 0,1,0,1,0,0,0,10,0,4, 192,168,1,50};
      uint8_t m[sizeof A]; Found f[FIND_MAX]; uint32_t me=0xC0A80128, mk=0xFFFFFF00; memcpy(m,A,sizeof m);
      int g=find_parse(m,sizeof m,0xC0A80132,me,mk,f)&&f[0].ip==0xC0A80132&&f[0].ha&&f[0].port==1883&&!strcmp(f[0].name,"Ho%s"  "e"), b=0;
      ck("search: one answer gives the name (as text) and the address",g);
      for(int i=0;i<(int)sizeof m;i++) b+=find_parse(m,i,0xC0A80132,me,mk,f); ck("search: every cut-off answer is refused",!b);
      m[sizeof m-4]=10; ck("search: an address outside the display's own subnet is refused",!find_parse(m,sizeof m,0xC0A80132,me,mk,f));
      m[sizeof m-4]=8; m[sizeof m-3]=8; ck("search: a public address is refused",!find_parse(m,sizeof m,0x08080132,me,mk,f));
      memcpy(m,A,sizeof m); m[2]=0; ck("search: a question is not an answer",!find_parse(m,sizeof m,0xC0A80132,me,mk,f));
      memcpy(m,A,sizeof m); m[13]='-'; ck("search: another service is ignored",!find_parse(m,sizeof m,0xC0A80132,me,mk,f));
      memcpy(m,A,sizeof m); m[56]=0xC0; m[57]=56; ck("search: a name that points at itself is refused",!find_parse(m,sizeof m,0xC0A80132,me,mk,f));
      uint32_t r=1; for(int k=0;k<200000;k++){ memcpy(m,A,sizeof m); for(int j=0;j<4;j++){ r=r*1103515245u+12345u; m[(r>>8)%sizeof m]=(uint8_t)(r>>16); } if(find_parse(m,sizeof m,0xC0A80132,me,mk,f)&&(f[0].ip&mk)!=(me&mk)) b++; }
      ck("search: 200000 damaged answers never give an address outside the subnet",!b);
      static const uint8_t B[]={0,0,0x84,0,0,0,0,2,0,0,0,2, 5,'_','m','q','t','t',4,'_','t','c','p',5,'l','o','c','a','l',0, 0,12,0,1,0,0,0,10,0,6, 3,'O','n','e',0xC0,12,
                                0xC0,12, 0,12,0,1,0,0,0,10,0,6, 3,'T','w','o',0xC0,12,
                                3,'t','w','o',0xC0,12, 0,33,0,1,0,0,0,10,0,8, 0,0,0,0,0x07,0x5C, 0xC0,12, 1,'x',0, 0,1,0,1,0,0,0,10,0,4, 192,168,1,51};
      int c=find_parse(B,sizeof B,0xC0A80133,me,mk,f);
      ck("search: an MQTT answer with two brokers gives both, with the announced port or 1883",c==2&&!f[0].ha&&!f[1].ha&&!strcmp(f[0].name,"One")&&f[0].port==1883&&!strcmp(f[1].name,"Two")&&f[1].port==1884&&f[1].ip==0xC0A80133);
      uint8_t w[sizeof B]; memcpy(w,B,sizeof B); w[11]=1;
      ck("search: an answer without an address means its sender, if that is in the own subnet",find_parse(w,sizeof w-17,0xC0A80133,me,mk,f)==2&&f[0].ip==0xC0A80133&&!find_parse(w,sizeof w-17,0x0A000001,me,mk,f));
      Found l[FIND_MAX], h={0xC0A80133,1883,1,"Home"}, q={0xC0A80133,1883,0,"One"}, z={0xC0A80133,1884,0,"Two"}; int ln=find_add(l,0,&q); ln=find_add(l,ln,&h); ln=find_add(l,ln,&q);
      ck("search: the same address and port is one result, with Home Assistant's name",ln==1&&l[0].ha&&!strcmp(l[0].name,"Home")); ln=find_add(l,ln,&z); ck("search: another port is another result",ln==2);
      for(uint32_t k=0;k<9;k++){ z.ip=0xC0A80140+k; ln=find_add(l,ln,&z); } ck("search: never more than four results",ln==FIND_MAX); }
    k=build_connect(b,"merakiplus-setup",NULL,NULL,NULL,NULL,30); ck("the first knock: no will, no user, no password",k==2+10+2+16&&b[9]==0x02);
    char path[]="/tmp/merakiplus_mqtt_selftest_conf_XXXXXX"; int fd=mkstemp(path);
    const char*c1="# test\nenabled = 1\nhost = 192.168.1.50\nport = 1884\nuser = merakiplus\npass = s3cret pw\nid = 3fa9c2d1\n";
    if(fd>=0){ if(write(fd,c1,strlen(c1))<0){} close(fd); }
    ck("mqtt.conf: key = value with spaces and comments",conf_load(path)&&cf.port==1884&&!strcmp(cf.host,"192.168.1.50")&&!strcmp(cf.pass,"s3cret pw")&&!strcmp(cf.base,"merakiplus")&&cf.discovery==1&&cf.live==1);
    const char*bad[]={"enabled = 0\nhost = 10.0.0.0\nid = ab\n","enabled = 1\nid = ab\n","enabled = 1\nhost = 10.0.0.0\n","enabled = 1\nhost = 10.0.0.0\nid = a/b\n",
                      "enabled = 1\nhost = 10.0.0.0\nid = ab\nbase = x/#\n","enabled = 1\nhost = 10.0.0.0\nid = ab\nport = 70000\n","enabled = 1\nhost = a b\nid = ab\n"};
    static const char*const why[]={"disabled","bad_host","bad_id","bad_id","bad_base","bad_port","bad_host"};
    ok=1; for(size_t i=0;i<sizeof bad/sizeof bad[0];i++){ fd=open(path,O_WRONLY|O_TRUNC); if(fd>=0){ if(write(fd,bad[i],strlen(bad[i]))<0){} close(fd); }
        if(conf_load(path)||strcmp(conf_err,why[i])){ ok=0; printf("     case %d: %s\n",(int)i,conf_err); } }
    ck("mqtt.conf refused: disabled, no host, no id, '/' in id, '#' in base, port > 65535, space in host",ok);
    fd=open(path,O_WRONLY|O_TRUNC); const char*c2="enabled = 1 # on\nhost = 10.0.0.0\nid = ab # random\nuser = u\npass =  a#b = c \n"; if(fd>=0){ if(write(fd,c2,strlen(c2))<0){} close(fd); }
    ck("mqtt.conf: a password keeps its '#', '=' and spaces; comments elsewhere still end the line",conf_load(path)&&!strcmp(cf.pass," a#b = c ")&&!strcmp(cf.id,"ab"));
    unlink(path);
    printf("== merakiplus_mqtt selftest: %s (%d checks, %d failed) ==\n",nf?"FAILED":"ALL OK",nt,nf);
    return nf?1:0;
}
#endif
