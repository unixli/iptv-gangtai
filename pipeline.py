#!/usr/bin/env python3
"""聚合多个上游 IPTV 订阅, 筛选港台频道, 探测可用性, 生成 result.m3u。

供 GitHub Actions 每日调用, 也可本地运行: python3 pipeline.py
"""
import concurrent.futures as cf
import json
import re
import shutil
import ssl
import subprocess
import time
import urllib.parse
import urllib.request
from collections import OrderedDict

UPSTREAMS = [
    "https://guovin.github.io/iptv-api/result.m3u",
    "https://raw.githubusercontent.com/CCSH/IPTV/main/live.m3u",
    "https://iptv-org.github.io/iptv/countries/hk.m3u",
    "https://iptv-org.github.io/iptv/countries/tw.m3u",
    "https://raw.githubusercontent.com/suxuang/myIPTV/main/ipv4.m3u",
]
MAX_PER_CHANNEL = 3
WORKERS = 50
TIMEOUT = 6
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"

HK_KEYWORDS = [
    "翡翠", "明珠", "无线", "TVB", "凤凰", "港台", "RTHK", "ViuTV", "Viu",
    "香港卫视", "耀才", "星空卫视", "美亚", "天映", "NOW", "有线", "开电视",
    "HOY", "香港国际财经", "环球电视",
]
TW_KEYWORDS = [
    "民视", "中视", "台视", "华视", "公视", "TVBS", "纬来", "三立", "东森",
    "中天", "年代", "非凡", "寰宇", "壹电视", "龙华", "靖天", "靖洋", "爱尔达",
    "ELTA", "博斯", "智林", "大爱", "人间卫视", "好消息", "原住民", "客家",
    "台湾", "台北", "国兴", "高点", "冠军电视", "华艺", "信大", "信吉", "天良",
    "富立", "霹雳", "金光", "华视新闻", "台视新闻", "中视新闻", "民视新闻",
    "八大", "龙祥",
    "三立新闻", "东森新闻", "中天新闻", "TVBS新闻", "寰宇新闻", "非凡新闻",
    "镜电视", "华艺中文", "华人戏剧", "采昌", "影迷数位", "CATCHPLAY",
    "CatchPlay",
]
HK_TW_KEYWORDS = HK_KEYWORDS + TW_KEYWORDS
# 这些名字含上面关键词但不是港台频道, 排除
EXCLUDE_KEYWORDS = ["韩国电影", "广东", "大湾区", "南方", "珠江", "广州", "深圳", "内蒙",
                    "特种兵", "火凤凰",
                    "CCTV", "CNN", "HBO", "BBC", "NHK", "AXN", "AMC", "CINEMAX",
                    "Discovery", "国家地理", "动物星球", "迪士尼", "半岛", "TLC"]

DEFAULT_CTX = ssl.create_default_context()
INSECURE_CTX = ssl.create_default_context()
INSECURE_CTX.check_hostname = False
INSECURE_CTX.verify_mode = ssl.CERT_NONE


def http_get(url, ua=UA, timeout=TIMEOUT, max_bytes=65536):
    req = urllib.request.Request(url, headers={"User-Agent": ua})
    try:
        r = urllib.request.urlopen(req, timeout=timeout, context=DEFAULT_CTX)
    except urllib.error.URLError as e:
        if isinstance(getattr(e, "reason", None), ssl.SSLError):
            r = urllib.request.urlopen(req, timeout=timeout, context=INSECURE_CTX)
        else:
            raise
    with r:
        return r.status, r.geturl(), r.read(max_bytes)


def read_stream(url, ua, limit, deadline_s):
    """持续读取至 limit 字节或 deadline, 返回 (status, 字节数, 耗时, 是否提前EOF, 尾部空闲秒)"""
    req = urllib.request.Request(url, headers={"User-Agent": ua})
    try:
        r = urllib.request.urlopen(req, timeout=TIMEOUT, context=DEFAULT_CTX)
    except urllib.error.URLError as e:
        if isinstance(getattr(e, "reason", None), ssl.SSLError):
            r = urllib.request.urlopen(req, timeout=TIMEOUT, context=INSECURE_CTX)
        else:
            raise
    t0 = time.time()
    total = 0
    last_data = t0
    eof = False
    with r:
        while total < limit and time.time() - t0 < deadline_s:
            chunk = r.read(65536)
            if not chunk:
                eof = True
                break
            total += len(chunk)
            last_data = time.time()
        return r.status, total, time.time() - t0, eof, time.time() - last_data


def normalize(name):
    n = name.strip().replace("臺", "台")
    n = re.sub(r"[\(（\[【][^)）\]】]*[\)）\]】]", "", n)
    n = re.sub(r"[\s「」\-_]+", "", n)
    n = re.sub(r"(FHD|HD|4K|8K|高清|备份|备用|蓝光)$", "", n, flags=re.I)
    n = re.sub(r"台$", "", n)
    return n.lower()


def is_hk_tw(name, group):
    if any(k.lower() in name.lower() for k in EXCLUDE_KEYWORDS):
        return False
    if any(k.lower() in name.lower() for k in HK_TW_KEYWORDS):
        return True
    return "港台" in group or "港澳台" in group or "埋堆堆" in group


def region_of(name, group):
    if any(k.lower() in name.lower() for k in HK_KEYWORDS):
        return "HK"
    if any(k.lower() in name.lower() for k in TW_KEYWORDS):
        return "TW"
    return "HK" if "港" in group else "TW"


def parse_m3u(text):
    entries = []
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        l = lines[i].strip()
        if l.startswith("#EXTINF"):
            url = lines[i + 1].strip() if i + 1 < len(lines) else ""
            if re.match(r"^https?://\S+$", url):
                name = l.rsplit(",", 1)[-1].strip()
                g = re.search(r'group-title="([^"]*)"', l)
                ua_m = re.search(r'http-user-agent="([^"]+)"', l)
                logo = re.search(r'tvg-logo="([^"]*)"', l)
                entries.append({
                    "name": name, "norm": normalize(name), "url": url,
                    "group": g.group(1) if g else "",
                    "ua": ua_m.group(1) if ua_m else UA,
                    "logo": logo.group(1) if logo else "",
                })
            i += 2
        else:
            i += 1
    return entries


MIN_BYTES = 128 * 1024      # 深度检测最低下载量
MIN_SPEED = 30 * 1024       # 最低持续速度 30KB/s (约240kbps, 低于此无法正常观看)
FFMPEG = shutil.which("ffmpeg")
MIN_FRAMES = 20             # 6 秒内至少解码出 20 帧真实视频才算可播


def playlist_segments(text, base_url):
    lines = [l.strip() for l in text.splitlines() if l.strip()]
    seq = 0
    m = re.search(r"#EXT-X-MEDIA-SEQUENCE:(\d+)", text)
    if m:
        seq = int(m.group(1))
    segs = []
    for i, l in enumerate(lines):
        if l.startswith("#EXTINF"):
            u = next((x for x in lines[i + 1:] if not x.startswith("#")), None)
            if u:
                segs.append(urllib.parse.urljoin(base_url, u))
    return seq, segs, "#EXT-X-ENDLIST" in text


def check(url, ua):
    try:
        status, final_url, body = http_get(url, ua)
    except Exception as e:
        return False, f"连接失败: {type(e).__name__}"
    if status != 200:
        return False, f"HTTP {status}"
    if not body:
        return False, "空响应"
    head = body.lstrip()[:200].lower()
    if head.startswith(b"<!doctype html") or head.startswith(b"<html"):
        return False, "HTML错误页"

    if not head.startswith(b"#extm3u"):
        # 直连流(flv/ts): 读满 8 秒, 要求后段仍在流动
        try:
            s, n, dt, eof, idle = read_stream(url, ua, 8 * 1024 * 1024, 8)
        except Exception:
            return False, "拉流中断"
        if s != 200 or n < MIN_BYTES or n / max(dt, 0.1) < MIN_SPEED:
            return False, f"持续拉流不足({n//1024}KB/{dt:.1f}s)"
        if eof and dt < 6:
            return False, f"流提前断开({dt:.1f}s)"
        if idle > 2:
            return False, f"后段停滞(空闲{idle:.1f}s)"
        return True, f"OK(直连流 {n//1024}KB/{dt:.1f}s)"

    text = body.decode("utf-8", "ignore")
    if "#EXT-X-STREAM-INF" in text:
        lines = [l.strip() for l in text.splitlines() if l.strip()]
        idx = next(i for i, l in enumerate(lines) if l.startswith("#EXT-X-STREAM-INF"))
        sub = next((l for l in lines[idx + 1:] if not l.startswith("#")), None)
        if not sub:
            return False, "master无子流"
        try:
            s2, final_url, body2 = http_get(urllib.parse.urljoin(final_url, sub), ua)
        except Exception:
            return False, "子流连接失败"
        if s2 != 200 or not body2.lstrip().lower().startswith(b"#extm3u"):
            return False, f"子流 HTTP {s2}"
        text = body2.decode("utf-8", "ignore")

    seq1, segs, ended = playlist_segments(text, final_url)
    if not segs:
        return False, "playlist无分片"
    total = 0
    t0 = time.time()
    for seg in segs[:3]:
        try:
            s, n, _, _, _ = read_stream(seg, ua, 1536 * 1024, 8)
        except Exception:
            return False, "分片拉取中断"
        if s != 200 or n == 0:
            return False, f"分片 HTTP {s}/空"
        total += n
    dt = time.time() - t0
    if total < MIN_BYTES or total / max(dt, 0.1) < MIN_SPEED:
        return False, f"带宽不足({total//1024}KB/{dt:.1f}s)"
    if not ended:
        # 直播边缘推进验证: 序号不前进 = 编码器已停/缓存旧片
        time.sleep(3)
        try:
            s3, _, body3 = http_get(final_url, ua)
            seq2, _, _ = playlist_segments(body3.decode("utf-8", "ignore"), final_url)
        except Exception:
            return False, "复检playlist失败"
        if s3 != 200 or seq2 <= seq1:
            return False, f"直播停滞(seq {seq1}->{seq2})"
    return True, f"OK({total//1024}KB/{dt:.1f}s, 直播推进)"


def ffmpeg_verify(url, ua):
    """真实解码 6 秒, 要求解出 >=MIN_FRAMES 帧视频 (淘汰加密/损坏/无视频流)"""
    cmd = [FFMPEG, "-hide_banner", "-loglevel", "error", "-stats",
           "-user_agent", ua, "-timeout", "8000000",
           "-analyzeduration", "5000000", "-probesize", "5000000",
           "-i", url, "-t", "6", "-map", "0:v:0", "-f", "null", "-"]
    try:
        p = subprocess.run(cmd, capture_output=True, timeout=35)
    except subprocess.TimeoutExpired:
        return False, "解码超时"
    err = p.stderr.decode("utf-8", "ignore")
    if "matches no streams" in err:
        return False, "无视频流"
    frames = re.findall(r"frame=\s*(\d+)", err)
    n = int(frames[-1]) if frames else 0
    if n >= MIN_FRAMES:
        return True, f"OK(解码{n}帧)"
    return False, f"解码失败(帧数{n})"


def main():
    t0 = time.time()
    channels = OrderedDict()
    stats = {}
    for src in UPSTREAMS:
        try:
            _, _, body = http_get(src, timeout=30, max_bytes=8_000_000)
            entries = parse_m3u(body.decode("utf-8", "ignore"))
        except Exception as e:
            print(f"[跳过] {src}: {e}", flush=True)
            stats[src] = {"error": str(e)}
            continue
        picked = 0
        for e in entries:
            if not e["norm"] or not is_hk_tw(e["name"], e["group"]):
                continue
            picked += 1
            ch = channels.setdefault(e["norm"], {"name": e["name"], "logo": e["logo"],
                                                 "urls": [], "maiduidui": False,
                                                 "region": region_of(e["name"], e["group"])})
            if "埋堆堆" in e["group"]:
                ch["maiduidui"] = True
            if e["url"] not in [u["url"] for u in ch["urls"]]:
                ch["urls"].append({"url": e["url"], "ua": e["ua"], "src": src})
            if not ch["logo"] and e["logo"]:
                ch["logo"] = e["logo"]
        stats[src] = {"total": len(entries), "hk_tw": picked}
        print(f"[上游] {src}: 共{len(entries)}, 港台{picked}", flush=True)

    tasks = [(norm, u) for norm, ch in channels.items() for u in ch["urls"]]
    print(f"候选频道 {len(channels)} 个, 待探测 URL {len(tasks)} 条", flush=True)
    results = {}

    def work(item):
        norm, u = item
        ok, reason = check(u["url"], u["ua"])
        if ok and FFMPEG:
            ok2, reason2 = ffmpeg_verify(u["url"], u["ua"])
            reason = reason2 if not ok2 else f"{reason} + {reason2}"
            ok = ok2
        return norm, u["url"], ok, reason

    with cf.ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for norm, url, ok, reason in ex.map(work, tasks):
            results[(norm, url)] = (ok, reason)

    out = ['#EXTM3U x-tvg-url="https://epg.51zmt.top:8000/e.xml"']
    alive_ch = 0
    alive_url = 0
    report = []
    for norm, ch in channels.items():
        kept = 0
        for u in ch["urls"]:
            ok, reason = results[(norm, u["url"])]
            report.append({"channel": ch["name"], "url": u["url"], "ok": ok, "reason": reason})
            if ok and kept < MAX_PER_CHANNEL:
                disp = re.sub(r"[\(（\[【][^)）\]】]*[\)）\]】]", "", ch["name"]).strip()
                logo = f' tvg-logo="{ch["logo"]}"' if ch["logo"] else ""
                grp = "埋堆堆频道" if ch["maiduidui"] else ("香港频道" if ch["region"] == "HK" else "台湾频道")
                out.append(f'#EXTINF:-1 tvg-name="{disp}"{logo} group-title="{grp}",{disp}')
                out.append(urllib.parse.quote(u["url"], safe=":/?&=%#[]@!$'()*+,;~"))
                kept += 1
                alive_url += 1
        if kept:
            alive_ch += 1

    with open("result.m3u", "w", encoding="utf-8") as f:
        f.write("\n".join(out) + "\n")
    summary = {
        "updated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "elapsed_s": round(time.time() - t0),
        "upstreams": stats,
        "candidate_channels": len(channels),
        "alive_channels": alive_ch,
        "alive_urls": alive_url,
    }
    with open("report.json", "w", encoding="utf-8") as f:
        json.dump({"summary": summary, "details": report}, f, ensure_ascii=False, indent=1)
    print(f"完成: 可用频道 {alive_ch}/{len(channels)}, 可用URL {alive_url}, "
          f"耗时 {time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()