"""Bird events inferred from the author's text, never from search or account metadata."""
import hashlib
import json
import math
import re
import unicodedata
from collections import Counter, defaultdict
from datetime import timedelta
from heapq import nlargest
from typing import Literal, get_args

from config.regions import region_from_text
from config.task_filters import published_at

Category = Literal["丢失寻鸟", "捡拾收留", "现场目击", "一般求助", "普通送养", "其他无关", "无法判断"]
CATEGORIES = get_args(Category)
LOST, FOUND, SEEN, HELP, ADOPT, OTHER, UNKNOWN = CATEGORIES
REVISION = 2
Reward = Literal["有偿", "无偿", "未说明"]
NO_REWARD = re.compile(
    r"(?:明确)?无偿(?:寻|找|求|帮|提供)|(?:^|[，,。!！\s])无偿(?:$|[，,。!！\s])|"
    r"(?:没(?:有)?|无|不(?:会|能|再)?(?:提供|给|支付|付)?|取消|没有能力支付|非)(?:任何|现金)?(?:有偿|酬谢|酬金|报酬|悬赏|奖励|赏金|重谢|红包)"
)
REWARD = re.compile(
    r"有偿(?!领养|收养|转让|出售|寄养|送养|代养)|重金(?!属)|悬赏|酬金|重谢|酬谢|报酬|赏金|谢金|感谢费|感谢金|"
    r"(?:必有|发|给|送|归还有|有|大)(?:个|大|\d{1,5}元?)?红包|奖励(?:现金|人民币|\d|[一二三四五六七八九十百千万])|"
    r"(?:转账|现金|答谢|奖励|给到|愿付|愿出|必付|给)\s*[¥￥]?\d{2,5}(?!\d)|"
    r"(?<!\d)\d{2,5}(?:元|块钱?|米)(?:寻|找|答谢|感谢|奖励|红包)|"
    r"(?:找到|找回|送回|归还|捡到|线索|寻鸟)[^,，。!！?？\n]{0,9}?(?<!\d)\d{2,5}(?:元(?!宝|旦)|块钱?)|"
    r"(?:赠予|赠送|提供).{0,6}(?:作为答谢|或现金)"
)
PARROTS = "玄凤 虎皮 牡丹鹦鹉 和尚鹦鹉 小太阳 金太阳 凯克 金刚鹦鹉 葵花鹦鹉 灰鹦鹉 亚马逊鹦鹉 折衷鹦鹉 吸蜜鹦鹉 太平洋鹦鹉 小绯胸 鸡尾鹦鹉 横斑鹦鹉".split()
PETS = "文鸟 珍珠鸟 金丝雀 玉鸟 八哥 鹩哥 鸽子 信鸽 赛鸽 画眉 十姐妹 芙蓉鸟 金青鸟 红子鸟".split()
BIRD = re.compile(r"鸟|鹦|虎皮|玄凤|小太阳|腮红鸡|和尚鹦|小牡丹|小鸡|鸽|八哥|鹩哥|金丝雀|脚环|🦜|🐦")
WILD = re.compile(r"麻雀|斑鸠|珠颈|翠鸟|喜鹊|白头鹎|乌鸦|燕子|猫头鹰|鸮|雀鹰|白鹭|夜鹭|伯劳|啄木鸟|山雀|画眉鸟摄影|白鹇|鹌鹑|野生鸟类")
GAME = re.compile(r"《云养鹦鹉》|在3D小鸟屋|3D小鸟屋安排|小鸟屋科学养鸟|小鸟方案|小鸟壁纸|逗猫神器|涂色画|棉花娃娃|小鸟玩偶|小鸟挂件制作|小鸟拼豆|3D打印宠物")
QUESTION = re.compile(
    r"(?:有没(?:有)?|有谁|谁|有人|如果|如有|要是|希望|若有|有没有好心人)[^,，。!！?？\n]{0,7}(?:捡|拾|抓到|收留|看见|见到|看到)|(?:求|麻烦|"
    r"请).{0,5}(?:留意|帮忙找)|(?:捡到|看到).{0,5}(?:我的|我家|请联系我|的好心人)"
)
OWNER = re.compile(
    r"寻鸟|寻宠启|寻(?:找)?(?:我家|我的|爱鸟|飞丢|丢失|走失|小鸟|鸟宝|玄凤|小太阳|虎皮|鹦鹉)|重金寻|有偿寻|走失(?:时间|地点)|丢失(?:时间|地点)|悬赏|酬金|必有重谢|"
    r"(?:我家|我的|本人|家里|朋友的|自己养的).{0,18}(?:飞走|飞丢|走丢|丢失|丢了|不见|走失|飞出|飞跑)|(?:我家|我的|本人).{0,5}(?:小鸟|鹦鹉).{0,4}(?:回来|"
    r"回家)|鸟没找到|飞丢了|丢鸟的第|已寻回"
)
FINDER = re.compile(
    r"(?:谁|哪|哪位|有谁|有人|哪个|有没有).{0,13}(?:丢了|丢的|丢失|走丢|飞丢|走失|飞走|丢啦|丢鸟|不见了)|谁家(?:的)?(?:小鸡|小鸟|玄凤|鹦鹉|鸟宝)[啊呀啦吗?？]|"
    r"(?:找|寻)(?:原|鸟|小鸟|鹦鹉)?(?:主人|失主)|招领|(?:主人|失主).{0,6}(?:来领|联系|快来|看到|刷到|接回)|认领|等家长|失主在哪|找鸟主"
)
PICKUP = re.compile(
    r"(?:捡|拾)(?:到|了|回|来|的|着|获|只|个|一|鸟|走)|(?:收留|救下|救了|救回|救到|捡|接收|救助)(?:了|的)?(?:一|两|只|个|小鸟|鹦鹉|玄凤|虎皮)|(?:已|正|先|"
    r"在|我|暂时)(?:经)?(?:暂养|收留|安置|收养)|带回(?:来|去|了)?家|抓了回来|暂时安置|妥善安置|进笼|纸箱装|临时窝|带回来了|抓到一只|抓住了|抓回来了|暂时养|捉到|已被收养|"
    r"(?:请|快|来|凭|等|速|待|无人|没人|欢迎|联系|信息|核对).{0,3}认领|来接走"
)
NOT_CAUGHT = re.compile(r"(?:没|未|不敢|没能|无法|抓不|未能).{0,3}(?:抓|捉|捕|救到|带回)|抓不住|抓不到|未抓获|已飞走|又飞走了|我已离开|飞回到屋顶|停留.{0,10}就飞")
SIGHT = re.compile(
    r"偶遇|遇到|遇见|目击|看到|看见|见到|发现|飞来|飞到|飞进|飞入|飞我|飞上|落在|落到|停在|有一只|来了一只|跑到我家|家里进了|路过.{0,6}有只|树上有|家里来|拍到只|窗外有只"
)
HELP_TEXT = re.compile(
    r"怎么办|怎么养|怎么喂|怎么救|怎么抓|怎么治|咋办|求助|求救|求科普|求鉴定|求解|求救助|求指导|有没有懂|有懂|帮我看看|帮忙看看|什么品种|什么鸟|啥鸟|啥鹦鹉|什么鹦鹉|正常吗|正常的吗|公母|"
    r"怎么了|咋了|能不能吃|不会养|喂什么|有啥需要注意|怎么回事"
)
ADOPTION = re.compile(
    r"转让|出(?:售|一只|两只|手养|自家|一对|特色)|送养|送人|免费送|找(?:个)?(?:新家|新主人|好人家|家长|领养|人领养)|求领养|谁要|有人要|换物|自提|不想养|养不了|没时间养|"
    r"没空养|领养|转这两只|转这两个"
)
EVENTS = (FOUND, SEEN, LOST)
RESOLVED = re.compile(
    r"已(?:经)?(?:成功)?(?:被)?(?:(?:原?主人|失主)?(?:认领|领走|接走|接回|领回)|归还|送还|送回原?主人|"
    r"找到(?:了)?(?:原?主人|失主)|找回|寻回|回家|归家|物归原主|结案)|"
    r"(?:原?主人|失主)(?:已经|已)?(?:来|过来)?(?:接回|领回|带回|领走|接走|认领)了|"
    r"(?:找到|联系上)了(?:真正[的地]?主人|原来[的地]?主人|原?主人|失主)|(?:终于|成功)找到(?:原?主人|失主)|找到(?:原?主人|失主)了|已还给(?:了)?原?主人|归还给了原?主人|归还了|"
    r"(?:给|联系上).{0,6}主人(?:打了个?电话)?[\s,。!]*(?:于是)?[\s,。!]*.{0,8}(?:历险记|旅程|寻主之旅)结束了|"
    r"(?:成功|终于)(?:找回|寻回)了|找回来了|回家成功|失而复得|物归原主|已找到(?:了)?(?=$|[!。.,\s)】])"
)
CONDITIONAL = re.compile(r"如果|要是|希望|但愿|祝|争取|盼|假如|假设|比如|是否|是不是|有没有|若|请问|等到|还没|尚未|没能|并未|未曾|不能|以为|并非|没有|疑似|听说|可能|一旦|早日|想要|尽快|争取|如何|怎样|怎么才能|万一|求助.*能")


def resolution_evidence(text):
    """Only close an event on an affirmative update, never an appeal or a reward condition."""
    text = re.sub(r'#[^#\s]+#?', ' ', TOPIC.sub(' ', normalized(text)))
    for match in RESOLVED.finditer(text):
        prefix = re.split(r'[。!?;\n]', text[:match.start()])[-1][-18:]
        suffix = text[match.end():].lstrip()
        if CONDITIONAL.search(prefix) or re.search(r'[没未不别想等若请能]$|不是$|还没能$', prefix):
            continue
        if match.group() in ('已领走', '已被领走', '已经领走', '已接走', '已被接走') and re.search(r'领养|送养|新主人', text):
            continue
        if re.match(r'(?:的?话|[嘛吗么呢?]|了?[?]|后|时|了?接走|线索|方法|教程|经验|技巧|攻略|案例|新家|领养|新主人|工作|地址|位置|目标|[,。 ]*(?:必有|有|给)?(?:重谢|酬谢|有偿|悬赏|奖励|红包))', suffix):
            continue
        if re.search(r'(又|再次|重新|仍然|依然|还没|还在).{0,6}(飞走|走丢|走失|丢了|飞丢|寻找|找主人|认领|找到)', suffix):
            continue
        return match.group()
    return ''


def resolved_category(text, category):
    if category in EVENTS:
        return category
    main = TOPIC.sub(' ', text)
    if category not in (None, UNKNOWN) or not (BIRD.search(main) or species_names(main)):
        return None
    if OWNER.search(main):
        return LOST
    if PICKUP.search(main) and not NOT_CAUGHT.search(main):
        return FOUND
    if SIGHT.search(main):
        return SEEN
    return None


def commercial_post(main):
    offer = re.search(r'(?:实价|售价)\s*:?\s*\d+.{0,25}(?:包邮|发顺丰)|定制标本框.{0,15}已售', main)
    return bool(offer and not re.search(r'走失|捡到|收留|寻主|失主|送养|领养|认领|寻鸟|飞丢|飞走|目击', main))


HISTORY = re.compile(
    r"长期收养|被我领养|被.{0,10}收养了|正式收养|养了.{1,4}个多月|已被.{1,10}收养|已找到.{1,12}收养|已(?:经)?(?:被)?(?:领养|收养)|已找到领养|已送养|已转交|决定(?:自己)?养|(?:捡回来|捡到|养|收留|收养|"
    r"带回)(?:了|快|有|差不多|已经|到现在|近|了快|了将近|大概|将近|了差不多|了一个|满|约|了近|了有|快要|了大概){0,3}(?:[一二三四五六七八九十几两半\d]+(?:个?月|年)|"
    r"[1-9]\d{2}天)|去年.{0,5}捡|[一二三四五六七八九十几两半\d]+年前.{0,6}捡"
)
TOPIC = re.compile(r"#([^#\n]{1,55}?)\[话题\]#?")
LOCATION = re.compile(
    r"(?:走失地点|丢失地点|发现地点|捡到地点|目击地点|地点|地址|坐标)\s*[:：]?\s*([^,。!?;，！？；\n#]{2,40})|(?:在|"
    r"于)([^,。！？!?，\n#]{2,28}?)(?:捡到|捡了|拾到|发现|看到|看见|目击|飞丢|走失|丢失|飞走|走丢)"
)
EVENT_TIME = re.compile(r"(?:20\d{2}年)?\d{1,2}月\d{1,2}[日号]|今天|今日|今早|今晚|昨天|昨日|昨晚|昨早|前天")


def normalized(value):
    text = unicodedata.normalize("NFKC", value or "").strip()
    return text.translate(str.maketrans("鳥鸚鵡撿認領誰來尋腳環飛", "鸟鹦鹉捡认领谁来寻脚环飞")).replace("玄风", "玄凤")


def source_text(row):
    title = normalized(row.get("title"))
    body = normalized(row.get("desc") or row.get("content") or row.get("content_text") or row.get("text"))
    return "\n".join(dict.fromkeys(part for part in (title, body) if part))


def fingerprint(text):
    return hashlib.sha256(text.encode()).hexdigest()


def species_names(text):
    species = [name for name in PARROTS + PETS if name in text]
    if not any(name in PARROTS for name in species) and re.search(r"鹦鹉|🦜", text):
        species.insert(0, "鹦鹉")
    return species


def features(text):
    """Character n-grams retain colloquial Chinese terms without a tokenizer."""
    tokens = re.findall(r"[\u4e00-\u9fff]{2,}", TOPIC.sub(" ", text[:900]))
    return {token[i:i+n] for token in tokens for n in (2, 3) for i in range(len(token) - n + 1)}


class ExampleClassifier:
    """Sparse cosine nearest neighbours trained only on reviewed examples."""

    def __init__(self, samples):
        self.labels = []
        self.index = defaultdict(list)
        self.known = {}
        for text, category in samples:
            if category == UNKNOWN or text in self.known or not text:
                continue
            self.known[text] = category
            grams = features(text)
            for gram in grams:
                self.index[gram].append((len(self.labels), math.sqrt(len(grams))))
            self.labels.append(category)

    def predict(self, text):
        grams = features(text)
        scores = Counter()
        for gram in grams:
            for i, norm in self.index.get(gram, ()):
                scores[i] += 1 / norm
        if not scores:
            return UNKNOWN, 0
        votes = Counter()
        for score, i in nlargest(5, ((s / math.sqrt(len(grams)), i) for i, s in scores.items())):
            votes[self.labels[i]] += score ** 2
        category, weight = votes.most_common(1)[0]
        similarity = max(scores.values()) / math.sqrt(len(grams))
        if similarity < 0.15 or weight < 0.68 * votes.total():
            return UNKNOWN, round(similarity, 2)
        return category, round(similarity, 2)


def rules(text, main, species, comment):
    if commercial_post(main):
        return OTHER, '明确交易广告'
    if not re.search(r"[\u4e00-\u9fffA-Za-z]", text):
        return (OTHER if comment and text else UNKNOWN), "缺少文字"
    if GAME.search(text) or re.search(r"生命教育|捕猎现场|公开课|找狗团队|养鸟生活bot|自己的小鸟玩具|羽毛花纹像虎斑|捡到.{0,4}(?:小猫|鸟窝|叶子|豆荚)|文创周边|捡鸟屎|捡来的猫|捡垃圾|动物园.{0,12}攻略|鸟类科普|画画教程|绘本故事|连着喂了|绘本|标本制作|幼猫领养|猫咪领养|作文[|《]|涂色画|画准|捡了一沓钱|捡.{0,8}羽毛|教程灵感", main):
        return OTHER, "游戏、商品或其他主题"
    wild = not species and WILD.search(text) and not re.search(r"脚环|谁的|失主|主人认领|寻鸟|飞丢|我家|我养", main)
    if wild:
        return (HELP if HELP_TEXT.search(main) else OTHER), "野鸟相关"
    if comment and (RESOLVED.search(main) or re.search(r"还给.{0,4}主人|联系上了|是我家的", main)) and not PICKUP.search(main):
        return UNKNOWN, "认领进展需核对评论人与原帖"
    if comment and re.fullmatch(r"(?:[好太真很]?可爱|帮顶|帮转|顶|蹲|祝?早日找到|好漂亮|加油|谢谢|抱抱|哈|好人一生平安)+", re.sub(r"\[.{1,12}?\]|\W", "", main)):
        return OTHER, "普通互动"
    owner = OWNER.search(main) or re.search(r"找飞丢|飞丢的|飞丢.{0,5}求助|飞走的第|飞走了.{0,10}天|飞走的,|附近丢的|丢鸟人|丢了这只|丢了.{0,6}没回来|飞出去了一整天|越狱了.{0,40}平台|都没有人见过吗|谁见过我|有谁见到我|我的.{1,6}飞出", main)
    finder = FINDER.search(main)
    question = QUESTION.search(main)
    pickup = PICKUP.search(main) or re.search(r"先捡起来|弄进屋|进了笼|装在.{0,3}笼|暂时.{0,5}带回", main)
    sight = SIGHT.search(main)
    bird = BIRD.search(text) or species or (comment and (pickup or sight or owner or "见过" in main)) or re.search(r"寻主|鸟主|飞进来|失主.{0,8}认领", main)
    if not bird and re.search(r"手表|腕表|捡漏|挂件|陶瓷|破表|小说|地摊|眼镜|绘本|野猫|铲屎官|流浪猫|流浪狗|狗狗|领养猫|小猫|寻找失物", main):
        return OTHER, "非鸟类物品或宠物"
    if not bird and not (finder or owner or pickup or sight or HELP_TEXT.search(main)):
        return OTHER, "未提及鸟类事件"
    if not bird and re.search(r"这是捡的|找失主|捡到的.{0,6}品种|没人认领|谁家的|求认领", main):
        return UNKNOWN, "疑似捡拾，缺少鸟种证据"
    if not bird:
        return None, "缺少鸟类描述"
    if "飞来飞去" in main and not (pickup or finder or owner or HELP_TEXT.search(main)):
        return OTHER, "日常飞行描述"
    if comment and not owner and not finder and not pickup and re.search(r"我.{0,15}(?:见过|看到|看见|见到|发现).{0,12}(?:这只|一只|小鸟|过它|它|了)|在.{2,20}(?:见过|看到|看见|见到)", main):
        return SEEN, "评论中的目击描述"
    if re.search(r"我家.{0,9}(?:走失|飞丢|丢了|飞走).{0,40}(?:又|却|还|结果).{0,5}捡", main, re.S):
        return UNKNOWN, "多起事件"
    if not main.strip() and re.search(r"#鸟飞进家里", text):
        return SEEN, "飞入家中话题，收留待核实"
    if re.search(r"(?:散步|走路|路上|上班).{0,7}遇见.{0,12}(?:小鸟|什么鸟|鹦鹉)", main):
        return SEEN, "路遇鸟类，品种待核实"
    if re.search(r"谁的鸟[?？].{0,10}捡到|捡到一只.{0,8}谁丢|谁家的.{0,12}(?:在我这|已收留)|捡到.{0,9}找(?:失主|原主人)|被我带回", main):
        return FOUND, "明确捡到或收留"
    if re.search(r"(?:有人|谁|有谁).{0,8}捡到.{0,12}吗|希望.{0,10}捡回家|有没有人.{0,15}收留.{0,8}我[家那的]", main) and not finder:
        return LOST, "询问是否有人捡到"
    if re.search(r"(?:谁的|谁家|失主|找主人).{0,20}(?:脚环|核对|在我这|快来领)|(?:来我家|飞到我家).{0,12}(?:月|周|天)了", main, re.S) and not question:
        return FOUND, "寻主及收留线索"
    if re.search(r"找鸟案例分享|寻宠团队|专业寻宠|观鸟人的|小鸟志愿者|上门喂猫|[小幼]猫.{0,6}领养|折耳猫|寻猫团队", main):
        return OTHER, "其他宠物、推广或观鸟"
    if re.search(r"找(?:一个)?爱鸟人士领养|个人原因.{0,12}(?:养不了|没时间|送养)", main) and not pickup:
        return ADOPT, "自养鸟转养"
    if re.search(r"丢失(?:时间|地点)|走失(?:时间|地点)|(?:有偿|重金|悬赏|紧急)寻鸟|捡到我(?:的)?(?:鸟|鹦鹉)|捡回重金|有人看见过这只鸟|丢失的第|捡到.{0,6}(?:有偿|给酬|麻烦联系|元酬谢)|有没有人.{0,12}捡到.{0,10}吗", main) and not re.search(r"寻主|谁家|失主|我捡到|本人捡到|帮它找|捡到.{0,10}找主人", main):
        return LOST, "丢失时间地点、悬赏或询问线索"
    if re.search(r"标题党|赎金|赎回|还给我|还给我们|爱鸟走失|不见啦|不慎飞出", main) and re.search(r"寻鸟|走失|丢了|飞走|不见啦|丢失|不慎飞出", main):
        return LOST, "原饲主求助"
    if not finder and re.search(r"捡到的朋友|希望.{0,10}捡回家|(?:丢|走失|飞走).{0,8}捡到.{0,10}请|(?:鹦鹉|小鸟|玄凤|小太阳).{0,10}(?:飞走了|飞丢了|丢失了|走丢了).{0,15}(?:好心人|帮忙|请|希望)", main):
        return LOST, "饲主询问线索"
    if re.search(r"已抓到|已抓住|被我领养|安置了|捡回家|装进了|进笼了|收养.{0,12}那天|在我这.{0,9}脚.{0,6}环|暂时收留|流浪.{0,10}洗澡|抓到了.{0,10}鹦鹉", main):
        return FOUND, "确认收留或捕获"
    if re.search(r"(?:手表|玩具|腕表|地摊|宠物店).{0,10}捡漏|捡(?:了|的|到|起)?(?:一块|一张|树杈|渣子|瓶子|鸟粮|话|个玩具)|破表|手表修复", main) and not finder:
        return OTHER, "非鸟类捡拾事件"
    if re.search(r"谁家还|谁家有这么|谁家小鸡这么|原来是我的|鸟捡.{0,4}(?:垃圾|钱|树枝)|捡(?:了|到|的)?(?:垃圾|树叶|羽毛|球)", main) and not owner:
        return OTHER, "日常内容"
    if (owner or question) and not finder and (question or not pickup):
        if owner or re.search(r"我[的家]|本人丢失|有偿|附近有捡到|丢.{0,4}天|有人捡到.{0,6}吗", main):
            return LOST, "寻鸟或询问他人是否捡到"
    if NOT_CAUGHT.search(main) and (sight or finder or re.search(r"树上|谁家|谁的", main)) and not re.search(r"后来.{0,8}(抓住|抓到|带回)|已.{0,5}安置", main):
        return SEEN, "明确未捕获或已经飞离"
    if pickup and not question and not re.search(r"(?:不要|如果|假如|有谁|有人|希望|怎么|没|能不能|想|才能|可以)捡|捡.{0,3}(?:石头|树枝|树杈|鸟蛋|垃圾|树叶|球|钱|卡片|玩具)|要带回家吗", main):
        return FOUND, "捡拾或安置描述"
    if finder and re.search(r"^(?:鹦鹉|玄凤|虎皮|小鸟)找失主\s*$", main):
        return FOUND, "明确寻找失主，需确认是否收留"
    if finder and "捡到一只鸟" in text and not question:
        return FOUND, "招领内容及捡拾话题"
    if finder and re.search(r"脚环.{0,8}(?:核对|认领|号码)|(?:提供|核对|报).{0,8}(?:脚环|信息|照片)|失鸟招领|已.{0,6}安置|抓住|装进|寻主未果|帮它找主人", main):
        return FOUND, "招领或核验特征"
    if finder and (sight or re.search(r"(?:谁|哪|有谁|有人).{0,12}(?:走丢|飞走|丢了|丢失|走失|丢啦|飞丢)|谁的鸟[?啊呀]", main)):
        return SEEN, "发现疑似走失鸟，收留情况待核实"
    if not finder and not pickup and (owner or re.search(r"(?:我|家|朋友).{0,12}(?:飞丢|走失|飞走|丢了)|丢失.{0,7}鹦鹉", main)):
        return LOST, "走失描述"
    if (ADOPTION.search(main) or re.search(r"找新家|工作原因无法照顾|崽崽找家|等待主人.{0,12}手养", text)) and not (pickup or sight or owner or re.search(r"流浪|捡|拾|丢|寻主|失主|认领|飞来|有人要问", text)):
        return ADOPT, "转养或交易"
    if re.search(r"(?:谁家|谁的).{0,12}(?:落外面|掉了)|是谁的鸟|遇到.{0,6}主动.{0,8}小鸟|(?:偶遇|路边看到|遇见|看到|看见).{0,9}(?:鹦鹉|玄凤|虎皮)|鸟在窗台|鸟飞进家里|我家来了一只鸟|.{2,12}广场.{0,10}寻主|(?:树上|门口|楼下|路边|阳台|公园).{0,8}有(?:一)?只", main):
        return SEEN, "疑似宠物鸟现场出现"
    if re.search(r"请文明观鸟|拍鸟|鸟类摄影", text) and not (species or pickup or finder):
        return OTHER, "观鸟记录"
    if sight and not question and re.search(r"飞进|飞来|飞入|飞到我家|飞到阳台|飞我|家里进了|我家来|(?:公园|小区|路边|树上|路上).{0,15}(?:发现|见到|看到|看见|有一只)", main):
        return SEEN, "现场出现，未确认收留"
    if (HELP_TEXT.search(main) or re.search(r"什么小鸟|是公.{0,4}还是母|取.{0,4}名字吗|帮我想想|是什么.{0,3}鹦鹉", main)) and not (finder or pickup or owner or sight or re.search(r"丢|飞走|捡|招领|寻鸟|收留", text)):
        return HELP, "咨询或救助"
    if HELP_TEXT.search(main) and "捡到一只鸟" in text and not (owner or finder or pickup):
        return UNKNOWN, "咨询中带有捡拾话题，需确认来源"
    if re.search(r"寻鸟启[事示]|宠物丢失", text) and not (finder or pickup or re.search(r"捡|拾|认领|失主|寻主|飞进|收留|谁家|领养|招领|谁丢|发现", text)):
        return LOST, "寻鸟话题且无招领描述"
    if re.search(r"捡到一只鸟|捡鸟|招领|认领|寻主|丢失|走失|飞丢|飞走|走丢|失主|收留|捡的|捡了|流浪|捡到|鸟丢|救助|捡回|有偿寻|寻鸟|飞进|飞来|飞入|跑出来|遇到|偶遇|鸟回家|主人在哪|谁的|谁家|脚环|领养|求助|发现|看到|看见", text):
        return None, "需结合上下文"
    if comment and re.search(r"我也|我家|我这|这里|见过|归家|找回|接走|在.{2,10}附近", main):
        return None, "可能提供新线索"
    if re.search(r"遇见|谁的鸟|捡来|小鸟越狱|有没有人.{0,6}见过|找到小鸟|鸟丢|公鸟还是母|认识这|谁养|谁丢|是家养|有人丢|逃跑|飞出|有只鹦鹉|不见了|抓到|抓住|鸟没了|跑了|飞失|飞跑", main):
        return None, "事件描述不完整"
    if len(re.findall(r"[\u4e00-\u9fff]", main)) < 5 and not re.search(r"日常|观鸟|养鸟|摄影|实拍|贴贴|友好计划", text):
        return UNKNOWN, "文字不足"
    return OTHER, "未见事件描述"


def classify(text, comment, model):
    main = TOPIC.sub(" ", text)
    category, reason = rules(text, main, species_names(text), comment)
    if category:
        return category, "规则", reason, category == UNKNOWN
    candidate, similarity = model.predict(text)
    # Similar stories with different narrators can describe opposite events.
    if candidate == OTHER and re.search(r"捡|认领|寻主|丢|收留|救助|失主|飞进|飞来|脚环|寻鸟|遇到|遇见|发现|飞走", text):
        candidate = UNKNOWN
    if candidate in (FOUND, SEEN, LOST) and (similarity < 0.35 or not (BIRD.search(text) or comment)):
        candidate = UNKNOWN
    review = candidate == UNKNOWN or similarity < 0.45
    return candidate, "近邻模型", f"{reason}，近邻相似度 {similarity:.2f}", review


TAG_PATTERNS = {
    "寻找主人": r"认领|寻(?:找)?(?:原|鸟)?主人|招领|失主|找(?:原|鸟)?主人|寻主|等家长|谁的|谁家.{0,8}丢|有没有人丢",
    "寻找领养": r"想要领养|求好心人收养|有没有好心人收养|(?<!不)找(?:人)?领养|求领养|求收养|找新家|找好人家|谁要|谁想养|有人想养|求收留|想领养|希望.{0,6}领养|求助领养",
    "求助": HELP_TEXT,
    "代发转述": r"帮转|代发|转发|帮朋友|转自|朋友捡|同学捡|别人捡|转述",
    "临时安置": r"收留|暂养|临时安置|暂时安置|暂时收养|暂时养|暂住|临时窝|暂时照顾",
    "受伤": r"(?<![没未无])受伤|流血|出血|腿伤|骨折", "虚弱": r"虚弱|奄奄一息|没有力气",
    "飞行困难": r"飞不动|无法飞|不会飞|不能飞|飞不起来", "亲人": r"(?<![不没])亲人|不怕人|主动上手",
    "疑似死亡": r"已死|去世|没救回来|去了鸟星|去鸟星了|已死亡|已离世|已经死|埋了|没能救活|没能活下来|葬送了它",
    "长期收养或转交": HISTORY,
    "需看更新": r"置顶评论|评论区更新|后续在评论",
}


def event_details(main, published, category):
    if category not in (FOUND, SEEN, LOST):
        return {}
    result = {}
    if place := LOCATION.search(main):
        address = next(part for part in place.groups() if part)
        if not re.search(r"\d{6,}|电话|微信|栋|单元|室|自己|我家|^家里|小时|分钟", address):
            region = region_from_text(address)
            result.update(地点原文=address, 事件省份=region.get("province"), 事件城市=region.get("city"))
    if match := EVENT_TIME.search(main):
        word = match[0]
        result["时间原文"] = word
        if published and word.startswith(("今", "昨", "前")):
            delta = {"今": 0, "昨": 1, "前": 2}[word[0]]
            result["推定日期"] = (published.date() - timedelta(days=delta)).isoformat()
    for label, pattern in [("颜色描述", r"[白黄绿蓝灰紫黑红橙粉]色|黄化|原始灰|白脸|蓝化|绿颊"),
                           ("数量原文", r"[一二三四五六七八九十两\d]+只(?:鸟|小鸟|鹦鹉|玄凤|虎皮|小太阳|牡丹|小鸡)")]:
        if matches := re.findall(pattern, main):
            result[label] = list(dict.fromkeys(matches))[:6]
    return {key: value for key, value in result.items() if value}


def reward_evidence(text):
    text = text.replace("[话题]", "").replace("#", " ").replace("\ufe0f", "").replace("\u20e3", "")
    text = text.translate(str.maketrans("償酬謝懸賞無報紅錢", "偿酬谢悬赏无报红钱"))
    negative = NO_REWARD.search(text)
    positive = REWARD.search(NO_REWARD.sub(" ", text))
    if negative and positive:
        return "未说明", "酬谢表述有冲突"
    if negative:
        return "无偿", negative[0].strip()
    if positive:
        return "有偿", positive[0]
    return "未说明", "未发现明确酬谢承诺"


def annotate(row, platform, comment, model, override=None, reward=None, *, resolved=None):
    text = source_text(row)
    main = TOPIC.sub(" ", text)
    species = species_names(text)
    if override:
        category, method, reason = override
        review = category == UNKNOWN
    else:
        category, method, reason, review = classify(text, comment, model)
    resolution = resolution_evidence(text) if not comment else ''
    if resolution and method != '人工复核':
        if row.get('bird_category') in EVENTS:
            category = row['bird_category']
            reward = row.get('bird_reward')
        elif category == UNKNOWN:
            category = resolved_category(text, category) or category
    if resolved is None:
        resolved = bool(resolution) and category in EVENTS and method != '人工复核'
    tags = [key for key, pattern in TAG_PATTERNS.items() if re.search(pattern, main)]
    if re.search(r"没(?:有)?(?:戴|带)?脚环|无脚环|不带脚环", main):
        tags.append("无脚环")
    elif re.search(r"脚环|脚上有环|脚上带环|脚上有.{0,3}环", main):
        tags.append("提及脚环")
    if category == FOUND and "长期收养或转交" not in tags and re.search(r"(?:收养|领养|捡回|带回家).{0,14}(?:半年|[一二三四五六七八九十两几1-9]年)|(?:[三四五六七八九十3-9]个多?月|半年)前.{0,5}捡|[一二三四五六七八九十两几1-9]年前.{0,6}捡|已经被.{0,6}领养|找到新家了", main):
        tags.append("长期收养或转交")
    if category != FOUND and "长期收养或转交" in tags:
        tags.remove("长期收养或转交")
    if category == FOUND and "小鸟去鸟星了" in text and re.search(r"离世|离开我|没有照顾好|永别|安息|离开世界", main) and "疑似死亡" not in tags:
        tags.append("疑似死亡")
    if category == OTHER:
        tags = []
    if comment:
        tags.append("评论提供")
    if reason == "多起事件":
        tags.extend([LOST, FOUND])
    if category == FOUND and re.search(r"带回家|带回来了|抓回家|安置了|抓住了|已抓到|进笼|抓到了", main):
        tags.append("已抓获或带回")
    if category == LOST:
        tags = [tag for tag in tags if tag not in ("寻找主人", "临时安置")]
    if category == FOUND and re.search(r"已被领养|已找到领养|已领养|不找领养", main) and "寻找领养" in tags:
        tags.remove("寻找领养")
    if category == HELP and "求助" not in tags:
        tags.append("求助")
    if category == FOUND and re.search(r"[一二三四五六七八九十\d]+(?:月份|个多月前)捡", main) and re.search(r"每天|一直养|最开始|几个月", main):
        tags.append("历史捡拾记录")
    if category == FOUND and "寻找领养" not in tags and re.search(r"求.{0,3}领养|找.{0,3}领养|希望.{0,8}领养|领养人|领养出去", main) and not re.search(r"不找领养|已找到领养", main):
        tags.append("寻找领养")
    if category == SEEN or "需确认是否收留" in reason:
        tags.append("收留未确认")
    if method != "人工复核" and ("需看更新" in tags or "需确认是否收留" in reason):
        review = True
    priority = {FOUND: 90, SEEN: 85, LOST: 60, HELP: 40, ADOPT: 15, OTHER: 0, UNKNOWN: 35}[category]
    if category in (FOUND, SEEN) and any(s in PARROTS or s == "鹦鹉" for s in species):
        priority += 5
    if "长期收养或转交" in tags or "历史捡拾记录" in tags:
        priority = min(priority, 30)
    if "疑似死亡" in tags:
        priority = min(priority, 10)
    if row.get("withdrawn") or row.get("lead_status") in ("withdrawn", "resolved", "dismissed"):
        priority = 0
    published = published_at(platform, row)
    if not published and (row.get("create_time") or row.get("pub_ts")):
        published = published_at("bili", {"create_time": row.get("create_time") or row.get("pub_ts")})
    details = event_details(main, published, category)
    details["判断依据"] = reason
    if category == LOST:
        if reward is None:
            reward, evidence = reward_evidence(text)
            if evidence == "酬谢表述有冲突":
                review = True
        else:
            evidence = "人工复核" if method == "人工复核" else "沿用原酬谢类型"
        details["酬谢依据"] = evidence
        if reward == "有偿":
            tags.append("悬赏寻鸟")
    else:
        reward = None
    if resolved and category in EVENTS:
        tags.insert(0, '已解决')
        priority, review = 0, False
        details['事件状态'] = '已解决'
        details['解决依据'] = '人工复核' if method == '人工复核' else resolution
    return dict(bird_category=category, bird_reward=reward, bird_method=method, bird_tags="、".join(tags),
                bird_species="、".join(species)[:255], bird_priority=priority, bird_review=review,
                bird_revision=REVISION, bird_details=json.dumps(details, ensure_ascii=False),
                bird_input_hash=fingerprint(text), bird_checked_ts=row.get("last_modify_ts") or 0)
