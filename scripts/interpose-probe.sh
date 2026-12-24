set -x
mkdir -p /tmp/ip; cd /tmp/ip
cat > i.c <<'C'
#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <dirent.h>
#include <sys/stat.h>
#include <sys/param.h>
#include <sys/mount.h>
#include <sys/attr.h>
#include <sys/mman.h>
static void say(const char*n){char b[64];int l=snprintf(b,64,"[%s]",n);extern ssize_t __write_nocancel(int,const void*,size_t);__write_nocancel(2,b,l);}
int open_nc(const char*,int,...) __asm("_open$NOCANCEL");
ssize_t read_nc(int,void*,size_t) __asm("_read$NOCANCEL");
ssize_t write_nc(int,const void*,size_t) __asm("_write$NOCANCEL");
int close_nc(int) __asm("_close$NOCANCEL");
int fcntl_nc(int,int,...) __asm("_fcntl$NOCANCEL");
int openat_nc(int,const char*,int,...) __asm("_openat$NOCANCEL");
int f_open(const char*p,int f,...){va_list a;va_start(a,f);int m=va_arg(a,int);say("open");return open(p,f,m);}
int f_openat(int d,const char*p,int f,...){va_list a;va_start(a,f);int m=va_arg(a,int);say("openat");return openat(d,p,f,m);}
int f_open_nc(const char*p,int f,...){va_list a;va_start(a,f);int m=va_arg(a,int);say("open_nc");return open_nc(p,f,m);}
int f_openat_nc(int d,const char*p,int f,...){va_list a;va_start(a,f);int m=va_arg(a,int);say("openat_nc");return openat_nc(d,p,f,m);}
ssize_t f_read(int d,void*b,size_t n){say("read");return read(d,b,n);}
ssize_t f_read_nc(int d,void*b,size_t n){say("read_nc");return read_nc(d,b,n);}
ssize_t f_write_nc(int d,const void*b,size_t n){say("write_nc");return write_nc(d,b,n);}
int f_close(int d){say("close");return close(d);}
int f_close_nc(int d){say("close_nc");return close_nc(d);}
int f_fstat(int d,struct stat*s){say("fstat");return fstat(d,s);}
int f_stat(const char*p,struct stat*s){say("stat");return stat(p,s);}
int f_lstat(const char*p,struct stat*s){say("lstat");return lstat(p,s);}
int f_fstatfs(int d,struct statfs*s){say("fstatfs");return fstatfs(d,s);}
int f_mkdir(const char*p,mode_t m){say("mkdir");return mkdir(p,m);}
int f_getattrlist(const char*p,void*l,void*b,size_t n,unsigned long o){say("getattrlist");return getattrlist(p,l,b,n,o);}
#define I(n,o) __attribute__((used,section("__DATA,__interpose"))) static struct{const void*a,*b;} i_##n={(void*)f_##n,(void*)o};
I(open,open) I(openat,openat) I(open_nc,open_nc) I(openat_nc,openat_nc) I(read,read) I(read_nc,read_nc) I(write_nc,write_nc) I(close,close) I(close_nc,close_nc) I(fstat,fstat) I(stat,stat) I(lstat,lstat) I(fstatfs,fstatfs) I(mkdir,mkdir) I(getattrlist,getattrlist)
C
cat > t.c <<'C'
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <dirent.h>
#include <fcntl.h>
#include <fts.h>
#include <copyfile.h>
#include <dlfcn.h>
#include <libproc.h>
#include <sys/stat.h>
#include <sys/proc_info.h>
#include <limits.h>
#define T(x) fprintf(stderr,"\n== %s: ",#x); x
int main(){ char b[4096];
T(FILE*f=fopen("/etc/hosts","r")); T(fgets(b,99,f)); T(fclose(f));
T(f=fopen("/tmp/ip/out","w")); T(fputs("x",f)); T(fflush(f)); T(fclose(f));
T(DIR*d=opendir("/tmp")); T(readdir(d)); T(closedir(d));
T(realpath("/tmp/ip/../ip",b)); T(getcwd(b,4096));
T(char t[]="/tmp/ip/aXXXXXX"); T(mkstemp(t)); T(char t2[]="/tmp/ip/aXXXXXX"); T(mkdtemp(t2));
T(char*p[]={"/tmp/ip/",0}); T(FTS*s=fts_open(p,FTS_PHYSICAL,0)); T(fts_read(s);fts_read(s)); T(fts_close(s));
T(copyfile("/etc/hosts","/tmp/ip/cp",0,COPYFILE_DATA));
T(void*o=dlsym(RTLD_DEFAULT,"open")); T(((int(*)(const char*,int,...))o)("/etc/hosts",0));
T(system("true"));
int fd[2];pipe(fd);struct pipe_fdinfo r,w;
int n=proc_pidfdinfo(getpid(),fd[0],PROC_PIDFDPIPEINFO,&r,sizeof r);proc_pidfdinfo(getpid(),fd[1],PROC_PIDFDPIPEINFO,&w,sizeof w);
fprintf(stderr,"\npipe %d size %zu r %llx/%llx w %llx/%llx\n",n,sizeof r,r.pipeinfo.pipe_handle,r.pipeinfo.pipe_peerhandle,w.pipeinfo.pipe_handle,w.pipeinfo.pipe_peerhandle);
struct stat st;fstat(fd[0],&st);fprintf(stderr,"ino %llu\n",st.st_ino);
fprintf(stderr,"sizeof stat %zu size at %zu\n",sizeof st,offsetof(struct stat,st_size));
if(!fork()){struct pipe_fdinfo c;proc_pidfdinfo(getpid(),fd[0],PROC_PIDFDPIPEINFO,&c,sizeof c);fprintf(stderr,"child %llx\n",c.pipeinfo.pipe_peerhandle);_exit(0);} sleep(1);
}
C
cc -w -dynamiclib -o i.dylib i.c && cc -w -o t t.c && DYLD_INSERT_LIBRARIES=$PWD/i.dylib ./t
for p in $(which bash) $(which python3) /opt/homebrew/bin/git /bin/ls; do DYLD_INSERT_LIBRARIES=$PWD/i.dylib $p --version 2>&1 | head -c 300; done
nm -gU i.dylib | head -3
