# proxy-pool

**Python scraper'ları için ban-farkında dönen proxy havuzu. Sadece standart kütüphane, thread-safe, tek dosya.**

[![CI](https://github.com/farukbagci/proxy-pool/actions/workflows/ci.yml/badge.svg)](https://github.com/farukbagci/proxy-pool/actions/workflows/ci.yml)
![Python 3.9+](https://img.shields.io/badge/python-3.9%2B-blue)
![License MIT](https://img.shields.io/badge/license-MIT-green)

🇬🇧 [English README](README.md)

Çoğu rotasyon kodu, bir proxy engellendiğinde iki yanlıştan birini yapıyor: ya onu tamamen atıyor,
ya da dövmeye devam ediyor. Bu ikisini de yapmıyor — proxy'yi bir süre kenara alıyor, geri
kalanlarla devam ediyor, süre dolunca tekrar oyuna sokuyor.

Asıl önemli kısım: **farklı hatalar farklı bekleme süresi hak eder.** Timeout ban değildir.
İkisini aynı saymak ya iyi proxy'leri çöpe atar ya da engellenmişleri dürtmeye devam eder.

```python
import requests
from proxy_pool import ProxyPool, RateLimited, Blocked

pool = ProxyPool.from_file("proxies.txt")

with pool.lease() as proxy:
    r = requests.get(url, proxies=pool.as_requests_dict(proxy), timeout=30)
    if r.status_code == 429:
        raise RateLimited(429)      # 5 dk kenarda, sonra exception aynen yükselir
    if r.status_code == 403:
        raise Blocked(403)          # 15 dk kenarda, sonra exception aynen yükselir
```

Blok temiz biterse proxy serbest bırakılır. Bir exception ile biterse proxy o exception'ın karşılık
geldiği süre kadar kenara alınır ve exception **aynen yükseltilir** — havuz senin hatanı yutmaz.

Aşağıdaki cooldown tablosu, Cloudflare korumalı bir yayıncı platformundan 80 worker ile ~48 req/s
hızında 3M kayıt çeken bir işin sonunda oturan tablodur. Başlangıç noktasıdır, kanun değil: kendi
hedefini ölç.

Kurulum yok. Repoyu klonla, komut satırı örnek listeyle hemen çalışır:

```bash
$ python -m proxy_pool --file examples/sample_proxies.txt --validate-only
examples/sample_proxies.txt: 6 parsed, 0 malformed, 1 duplicate (7 non-comment lines)
```

---

## Kapsam ve amaç

Bu kütüphane sadece rotasyon defterini tutar: sırada hangi proxy var ve hata alan biri ne kadar
dinlenecek. Toplamaya **yetkin olduğun** veriler için: kendi sistemlerin, lisanslı kaynaklar,
şartları buna izin veren kaynaklar veya sözleşmeyle üstlendiğin işler.

`robots.txt`, sitenin kullanım şartları ve ilgili mevzuat kullanıcının sorumluluğundadır. Hiçbir
yere giriş yapmaz: CAPTCHA çözme yok, oturum veya hesap credential'ı yok, login akışı yok, paywall
ya da erişim kontrolü aşan hiçbir şey yok. Dokunduğu tek kimlik bilgisi kendi proxy'lerininki ve
işinin yarısı zaten onları loglarından uzak tutmak. Proxy havuzu veri toplamayı hukuka uygun hale
getirmez; sadece zaten kullanma hakkın olan adresler arasında istekleri dağıtır.

## İçindekiler

- [Rotasyon stratejileri](#rotasyon-stratejileri)
- [lease kullanımı](#lease-kullanimi)
- [Cooldown süreleri](#cooldown-süreleri)
- [Kalıcılık: restart sonrası](#kalıcılık-restart-sonrası)
- [Health check](#health-check)
- [Komut satırı](#komut-satırı)
- [Proxy dosya formatları](#proxy-dosya-formatları)
- [Uçtan uca örnek](#uçtan-uca-örnek)
- [API](#api)

## Rotasyon stratejileri

```python
pool = ProxyPool.from_file("proxies.txt", strategy="round_robin")
```

| Strateji | Nasıl seçer | Ne zaman | Dikkat |
|---|---|---|---|
| `random` *(varsayılan)* | kenarda olmayanlar arasından rastgele | neredeyse her zaman, özellikle çok thread'li işlerde | yok — güvenli varsayılan bu |
| `round_robin` | dosya sırasına göre sıradaki müsait proxy | tek thread'li işler, ya da debug ederken tekrarlanabilir sıra istediğinde | eşzamanlılıkta listenin başı dayağı yer |
| `least_recently_used` | en uzun süredir boşta duran müsait proxy | istek başına ücretlendirilen ya da IP başına kotası olan proxy'ler | sadece yavaş olan bir proxy, boşa düşer düşmez tekrar sıraya girer |

### Eşzamanlılıkta neden rastgele, round-robin değil

Round-robin daha adil görünür ama daha kötü davranır. 80 worker tek bir cursor'dan çekerken
thread'ler aralarındaki mesafeyi korumaz — yavaş isteklerin etrafında senkronize olurlar ve
cursor'a hep birlikte varırlar. Listenin başındaki proxy'ler trafiğin orantısız bir kısmını
taşımaya başlar: rate limit'e ilk onlar çarpar, ilk onlar işaretlenir ve havuz **baştan** çürür,
kuyruk taraf neredeyse hiç kullanılmaz.

Rastgele seçimde senkronize olunacak bir cursor yoktur. Her thread bağımsız seçer, yük havuza düz
dağılır ve karşı tarafta IP başına istek sayan ne varsa hiçbir adres göze batmaz.

`least_recently_used`'ı proxy'nin istek başına para ettiği ve harcamayı havuza eşit yaymak
istediğin durumlarda kullan — doğal görünmek için değil.

<a id="lease-kullanimi"></a>

## lease kullanımı

`lease()`, `get()` / `ban()` / `release()` üçlüsünün üzerine geçirilmiş bir context manager'dır:

```python
with pool.lease() as proxy:
    ...
```

- **temiz çıkış** → proxy serbest bırakılır
- **exception** → proxy ilgili cooldown kadar kenara alınır, exception sonra aynen yükseltilir
- **müsait proxy yok** → `with` satırında `PoolExhausted` yükselir; önce bir dakika beklemesini
  istiyorsan `wait=60` ver

Bir lease **tekel bir kiralama değildir.** Aynı proxy'yi iki thread aynı anda tutabilir; zaten
proxy sayısından fazla worker çalıştırdığında istediğin de budur. Lease'in garanti ettiği şey ban
defterinin doğru tutulmasıdır, karşılıklı dışlama değil — adres başına tek istek uçsun istiyorsan
worker sayısını `pool.size` ile sınırla.

Exception'lar üç adımda tanınır: senin kaydettiğin sınıflar, `ProxyFailure` alt sınıfları, sonra
exception sınıfının **adına** göre çalışan yerleşik tablo — yani `requests.exceptions.ReadTimeout`,
`httpx.ConnectTimeout` ve `urllib3.exceptions.ProxyError` hiçbiri import edilmeden anlaşılır.

```python
pool.map_exception(requests.Timeout, "timeout")
pool.map_exception(requests.HTTPError, None)   # 404 bir cevaptır, proxy'nin suçu değil
```

`None` demek *bunun için asla kenara alma* demek. Kendi hataların için kullan — parser'ının
fırlattığı bir `KeyError` sana beş dakika proxy'ye mal olmamalı. `KeyboardInterrupt` ve
`SystemExit` zaten hiçbir şeyi kenara almadan geçer.

Blok içinde sadece HTTP hataları için değil, **ters gelen her şey için** exception fırlat. Bir işte
geçici olarak boş dönen bir sayfa hata değil "sonuçlar bitti" diye okundu; crawl erken bitti ve
verinin %27'si sessizce eksik kaldı. Satır olması gereken yerde boş body bir hatadır — fırlat,
proxy'yi kenara al, tekrar dene.

## Cooldown süreleri

```python
COOLDOWNS = {
    "rate_limited": 300,   # 429  - IP kısılmış, gerçek bir mola ver
    "blocked":      900,   # 403 / challenge - yumuşak ban say
    "timeout":      120,   # genelde geçici, kısa mola
    "server_error":  60,   # 5xx hedefin sorunu, proxy'nin değil
    "default":      300,
}
```

Havuz bazında değiştir, ya da cevap sana tam süreyi söylediyse ban bazında:

```python
pool = ProxyPool.from_file("proxies.txt", cooldowns={"blocked": 1800})

retry_after = r.headers.get("Retry-After", "")
if retry_after.isdigit():
    pool.ban(proxy, "rate_limited", seconds=int(retry_after))
```

## Kalıcılık: restart sonrası

Uzun süren bir harvest mutlaka restart yer — deploy, OOM kill, makine yeniden başlar. State
tutmazsan restart'tan sonraki ilk dakika, zaten yanmış olan bütün proxy'leri bir kez daha yakar;
çünkü yeni process onların kenarda olduğunu bilmiyordur.

```python
pool.save_state("pool_state.json")                        # kapanışta ve birkaç bin istekte bir
pool = ProxyPool.from_file("proxies.txt", state="pool_state.json")   # açılışta
```

Cooldown'ı çoktan dolmuş kayıtlar yüklenirken atılır, yani bir saat sonra başlattığın process
tertemiz başlar. Ban sayaçları korunur — `most_banned`'ı restart'lar arasında anlamlı kılan da
budur.

**State dosyasında credential yoktur.** Her proxy `sha256(proxy_url)` ile tanımlanır, URL'nin
kendisiyle değil:

```json
{
  "version": 1,
  "saved_at": 1798761600.0,
  "entries": {
    "9f2c...e41a": { "until": 1798762500.0, "bans": 3 }
  }
}
```

Host yok, port yok, kullanıcı adı yok, şifre yok. Bir hata raporuna eklenen, yanlışlıkla commit
edilen veya container image'ında unutulan state dosyası hiçbir şey sızdırmaz — hash'lenmesinin tek
sebebi budur. Yazma işlemi atomiktir (geçici dosya + rename), yani kayıt sırasında çöken bir
process eski state'i bozamaz.

Yarım kalmış veya elle düzenlenmiş bir state dosyası, dosya yolunu içeren bir `ValueError`
fırlatır. State bir cache olduğu için bunu yakalayıp temiz bir havuzla devam etmek gayet makul:

```python
try:
    pool.restore_state(STATE)
except ValueError as exc:
    log.warning("kullanılamaz state dosyası yok sayıldı: %s", exc)
```

## Health check

İşe başlamadan önce bütün proxy'leri eşzamanlı yokla ve ölüleri kenara al; ilk bin istek onları
tek tek keşfetmekle harcanmasın:

```python
report = pool.health_check("https://example.com/robots.txt", timeout=10, workers=20)

print(ProxyPool.health_summary(report))
# {'total': 105, 'ok': 91, 'slow': 8, 'failed': 6}

for health in report.values():
    if not health.ok:
        log.warning("eleniyor %s: %s", health.masked, health.error)
```

- `ok` — `slow_after` saniyenin altında cevap verdi (varsayılan 5)
- `slow` — cevap verdi ama yavaş. Kenara alınmaz, çünkü çalışıyor. 80 worker'lı bir işi dibe çeken
  tam olarak bunlardır.
- `failed` — exception fırlattı ya da HTTP ≥ 400 döndü. Kenara alınır (`bench_failures=False` ile
  sadece raporlanır).

HTTP çağrısı dışarıdan verilebilir. `fetch_fn(proxy, url, timeout)` **tamsayı** bir status code
döndürmeli ve transport hatasında exception fırlatmalı; varsayılanı `urllib` kullanır ve
http/https proxy'leri kapsar. socks5 için, TLS impersonation için ya da testlerde sahte bir
fetcher için kendininkini ver — test suite'inin tamamen offline çalışmasının sebebi bu seam'dir.
`int` dışında bir şey döndüren `fetch_fn`, `failed` olarak raporlanır: unutulmuş bir `return`
yüzünden ölü bir havuz sağlıklı görünmesin.

```python
def fetch(proxy, url, timeout):
    r = requests.get(url, proxies={"http": proxy, "https": proxy}, timeout=timeout)
    return r.status_code

report = pool.health_check("https://example.com/", fetch_fn=fetch)
```

## Komut satırı

```bash
$ python -m proxy_pool --file proxies.txt --validate-only
proxies.txt: 104 parsed, 1 malformed, 3 duplicate (108 non-comment lines)
  malformed lines: 41

$ python -m proxy_pool --file proxies.txt --check https://example.com/
proxies.txt: 104 parsed, 0 malformed, 0 duplicate (104 non-comment lines)
checking 104 proxies against https://example.com/ (timeout 10s, 20 workers)
  ok        0.31s  http://***:***@1.2.3.4:8080
  slow      6.02s  http://***:***@1.2.3.5:8080
  failed    9.98s  http://***:***@1.2.3.6:8080  TimeoutError: timed out
104 checked: 91 ok, 8 slow, 5 failed
```

Her şey maskelenir ve bozuk satırlar **sadece satır numarasıyla** raporlanır — parse edilemeyen bir
satırın içinde çalışan bir şifre duruyor olabilir.

| Parametre | Anlamı |
|---|---|
| `-f` / `--file PATH` | okunacak proxy listesi (zorunlu) |
| `--check URL` | her proxy'yi bu URL'ye karşı yoklar |
| `--validate-only` | sadece parse eder, ağa hiç çıkmaz |
| `--timeout SANIYE` | `--check` için istek başına timeout (varsayılan 10) |
| `--workers N` | `--check` için eşzamanlı yoklama sayısı (varsayılan 20) |
| `--slow-after SANIYE` | bunun üstündeki gecikme "yavaş" sayılır (varsayılan 5) |
| `--version` | sürümü yazar ve çıkar |

Çıkış kodları: `0` sorun yok, `1` kullanılabilir bir şey yok (hiç proxy parse edilmedi ya da
hepsi check'te düştü), `2` dosya okunamadı veya bir parametre anlamsız.

## Proxy dosya formatları

Satır başına bir tane. Boş satırlar ve `#` yorumları atlanır, tekrarlar silinir. Dosya
`utf-8-sig` olarak okunur, yani bir Windows editöründen gelen BOM ilk host'a yapışmaz.

```
host:port
host:port:kullanici:sifre
http://host:port
http://kullanici:sifre@host:port
socks5://kullanici:sifre@host:port
```

Kabul edilen şemalar: `http`, `https`, `socks4`, `socks4a`, `socks5`, `socks5h`.

Parse katı davranır, çünkü proxy listesi iş başladıktan sonra bozuk olduğunu fark ettiğin tek
girdidir. Host eksik ya da bozuksa, port 1–65535 aralığında ondalık bir sayı değilse veya şema
yukarıdakilerden biri değilse satır **bozuk** olarak raporlanır — içeriğiyle değil, sadece satır
numarasıyla. Yani `1.2.3.4:99999`, `:8080`, `hello:world` ve `1.2.3.4:8080 # veri merkezi, NL`
hepsi baştan elenir; ilk gerçek isteğinde patlayan bir proxy URL'ine dönüşmezler.

`host:port:kullanici:sifre` biçiminde kimlik bilgileri URL'e percent-encode edilerek yazılır, yani
içinde `/` veya `#` geçen bir şifre bile istemcilerin doğru ayrıştırdığı bir URL üretir. Tam
yazılmış bir URL ise harfi harfine korunur — şemayı yazan kişi, sonrasının kodlamasından da
sorumludur.

```python
>>> ProxyPool.parse_line("1.2.3.4:8080:demo:p/w")
'http://demo:p%2Fw@1.2.3.4:8080'
>>> ProxyPool.parse_line("1.2.3.4:99999") is None
True
```

## Kimlik bilgileri loglarına asla düşmez

Proxy listelerinde genelde `kullanıcı:şifre` var. `mask()` bunları siliyor; `stats()`, `repr()`,
`ProxyHealth`, komut satırı ve state dosyası hepsi bunu kullanıyor — yani havuz durumunu bir log
dosyasına, bir stack trace'e veya bir hata raporuna hiçbir şey sızdırmadan yazdırabilirsin.

```python
>>> ProxyPool.mask("http://user:secret@1.2.3.4:8080")
'http://***:***@1.2.3.4:8080'

>>> pool.stats()
{'total': 105, 'available': 98, 'benched': 7, 'total_bans': 31,
 'most_banned': [('http://***:***@1.2.3.4:8080', 6)], 'strategy': 'random'}
```

`most_banned`'ı birkaç bin istekte bir loglamaya değer — sürekli geri gelen bir proxy, parasını
ödediğin ölü yüktür.

## Uçtan uca örnek

Açılışta health check, iş sırasında lease, çıkışta state kaydı:

```python
import atexit
import logging

import requests
from proxy_pool import ProxyPool, RateLimited, Blocked, ServerError, PoolExhausted

log = logging.getLogger("harvest")
STATE = "pool_state.json"

pool = ProxyPool.from_file("proxies.txt", state=STATE, strategy="random")
pool.map_exception(requests.Timeout, "timeout")
pool.map_exception(requests.ConnectionError, "timeout")
pool.map_exception(requests.HTTPError, None)     # hedefin cevabı, proxy'nin suçu değil

# 1. zaten ölü olanları, üzerlerine gerçek istek harcamadan ele
report = pool.health_check("https://example.com/robots.txt", timeout=10, workers=20)
log.info("havuz durumu: %s", ProxyPool.health_summary(report))
for health in report.values():
    if not health.ok:
        log.warning("kötü proxy %s: %s", health.masked, health.error)

# 2. kenardakileri restart'lar arasında koru (save_state'i periyodik de çağır:
#    kernel seni öldürdüğünde atexit çalışmaz)
atexit.register(pool.save_state, STATE)


def fetch(url, attempts=5):
    for attempt in range(1, attempts + 1):
        try:
            with pool.lease(wait=60) as proxy:
                r = requests.get(url, proxies=pool.as_requests_dict(proxy), timeout=30)
                if r.status_code == 429:
                    raise RateLimited(r.headers.get("Retry-After", "?"))
                if r.status_code == 403:
                    raise Blocked(url)
                if r.status_code >= 500:
                    raise ServerError(r.status_code)
                if not r.text.strip():
                    raise Blocked("boş body")   # bunu asla "sonuçlar bitti" sanma
                return r.text
        except PoolExhausted:
            log.error("bütün havuz kenarda: %s", pool.stats())
            raise
        except (RateLimited, Blocked, ServerError, requests.RequestException) as exc:
            log.warning("deneme %s/%s başarısız: %s", attempt, attempts, exc)
    raise RuntimeError("{0} denemeden sonra pes edildi".format(attempts))
```

## API

| Metot | Ne yapar |
|---|---|
| `ProxyPool(proxies, cooldowns=None, strategy="random")` | proxy URL listesinden oluşturur |
| `ProxyPool.from_file(path, state=None, ...)` | metin dosyasından oluşturur, istersen state'i geri yükler |
| `ProxyPool.load_state(path, proxies, missing_ok=True)` | listeden oluşturur ve kayıtlı ban'ları geri yükler |
| `ProxyPool.parse_file(path)` | dosyayı `ParseResult(proxies, malformed_lines, duplicates, lines_read)` olarak parse eder |
| `ProxyPool.parse_line(line)` | tek satırı proxy URL'ine çevirir, olmazsa `None` |
| `pool.lease(wait=0, fallback_reason="default")` | context manager: hatada otomatik ban, başarıda otomatik release |
| `pool.map_exception(exc_type, reason)` | exception → cooldown eşlemesi; `None` "asla banlama" demek |
| `pool.reason_for_exception(exc, fallback="default")` | `lease()` bu exception'a ne yapardı |
| `pool.get()` | stratejiye göre müsait proxy, hepsi kenardaysa `None` |
| `pool.get_blocking(timeout=300)` | biri boşalana kadar bekler; havuz tamamen banlıysa `None` |
| `pool.ban(proxy, reason, seconds=None)` | reason'ın süresi kadar, ya da verdiğin süre kadar kenara alır |
| `pool.release(proxy)` | erken geri alır |
| `pool.health_check(url, timeout, workers, slow_after, fetch_fn, bench_failures, bench_reason)` | eşzamanlı yoklama → `{proxy: ProxyHealth}` |
| `ProxyPool.health_summary(report)` | `{'total', 'ok', 'slow', 'failed'}` |
| `pool.save_state(path)` | hash'li ban sürelerini yazar; kayıt sayısını döner |
| `pool.restore_state(path, missing_ok=True)` | geri yükler; kaç proxy'nin kenara alındığını döner |
| `ProxyPool.fingerprint(proxy)` | state dosyasında anahtar olarak kullanılan sha256 |
| `pool.as_requests_dict(proxy)` | requests / httpx / curl_cffi için `{"http": ..., "https": ...}` |
| `pool.mask(proxy)` | log için güvenli metin |
| `pool.stats()` | havuz durumu özeti |
| `pool.size` / `pool.available` | sayılar |

Değerler ve sabitler:

| İsim | Nedir |
|---|---|
| `ParseResult` | `.proxies`, `.malformed_lines`, `.duplicates`, `.lines_read`; `len()` proxy sayısını verir |
| `ProxyHealth` | `.proxy`, `.status`, `.latency`, `.error`, ayrıca `.masked` ve `.ok` |
| `COOLDOWNS` | varsayılan sebep → saniye tablosu |
| `STRATEGIES` | `("random", "round_robin", "least_recently_used")` |
| `PROXY_SCHEMES` | proxy listesinde kabul edilen şemalar |
| `STATE_VERSION` | state dosyalarına yazılan sürüm |

Exception'lar: `RateLimited`, `Blocked`, `ServerError` (hepsi `ProxyFailure`, lease içinde
fırlatılır) ve `PoolExhausted`.

`get()`'in `None` dönmesi bir uç durum değil, **gerçek bir sinyal**: bütün havuzun kenarda. Boşuna
dönmek yerine dur ve geri çekil.

```python
proxy = pool.get_blocking(timeout=300)
if proxy is None:
    raise RuntimeError("tüm havuz banlı: {0}".format(pool.stats()))
```

## Kurulum

Sadece standart kütüphane. Python 3.9+.

```bash
git clone https://github.com/farukbagci/proxy-pool
cd proxy-pool
python -m pytest tests/ -q     # 149 passed
```

Sonra `proxy_pool.py`'ı scraper'ının yanına koy. `pytest` sadece testleri çalıştırmak için gerekli;
kütüphanenin kendisi standart kütüphane dışında hiçbir şey import etmiyor.

---

## İlgili araçlar

Tek bir pipeline için yazılmış beş repo, hâlâ da öyle okunuyor. `anti-bot-field-guide` neyle karşı
karşıya olduğunu söyler, `cloudflare-bypass-toolkit` en sık çıkan cevabı halleder,
`scraper-skeleton` işi yürütür, bu havuz ona adres besler, `jsonl-qc` sonucun teslim edilebilir
olup olmadığına karar verir.

| Repo | Ne yapıyor |
|---|---|
| [scraper-skeleton](https://github.com/farukbagci/scraper-skeleton) | Bu havuzun beslediği orkestrasyon katmanı: sınırlı eşzamanlılık, retry, çökme sonrası resume, sayım mutabakatı |
| [anti-bot-field-guide](https://github.com/farukbagci/anti-bot-field-guide) | Seni hangi anti-bot ürününün engellediğini teşhis et — login duvarında proxy döndürmek havuzu boşa harcar |
| [cloudflare-bypass-toolkit](https://github.com/farukbagci/cloudflare-bypass-toolkit) | Cevap Cloudflare çıktıysa: challenge'ı proxy başına bir kere geç, sonra tarayıcısız devam et |
| [jsonl-qc](https://github.com/farukbagci/jsonl-qc) | Çıkanı doğrular: şema, doluluk oranı, tekrar, baseline'a göre sapma |

---

## Katkı

[CONTRIBUTING.md](CONTRIBUTING.md) dosyasına bak. En önemli iki kural: runtime bağımlılığı yok ve
testlerde ağ yok.

## Lisans

MIT — [LICENSE](LICENSE) dosyasına bak.
