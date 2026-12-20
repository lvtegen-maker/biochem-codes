#!/usr/bin/env python3
"""
Автосборщик актуальных кодов анализов для BioChem Lab / Atlas.
Источники:
  - Smartlab: sitemap.xml -> подбор слагов -> код со страницы карточки
  - Synevo:   sitemap-0.xml (/tests/<code>) -> имя из __NEXT_DATA__ / <h1> / <title>
  - DILA:     price.html?tab=&page=N&per-page=15 -> /program/<code>_<slug>.html

Предохранитель: если сеть отвалилась или нашлось < 40% атомарных тестов,
прежние значения для этой сети из lab_packages.json не перезаписываются.
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
import gzip
import html
import json
from pathlib import Path
import re
import ssl
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parent.parent
OUT_FILE = ROOT / "lab_packages.json"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "uk-UA,uk;q=0.9,ru;q=0.8",
    "Accept-Encoding": "gzip",
}
CTX = ssl.create_default_context()

# Стартовая база (intl и prep хранятся постоянно, а текстовые заглушки UA сработают как фолбэк)
SEED_ITEMS = {
    "a_hba1c":        {"smartlab": "Глікований гемоглобін (HbA1c)", "synevo": "HbA1c", "dila": "HbA1c", "intl": "HbA1c (Glycated Hemoglobin)", "prep": "Можно не строго натощак"},
    "a_insulin":      {"smartlab": "Інсулін", "synevo": "Інсулін", "dila": "Інсулін", "intl": "Fasting Insulin", "prep": "Натощак 8–12 ч"},
    "a_biliDir":      {"smartlab": "код 8011 (Білірубін прямий)", "synevo": "Білірубін прямий", "dila": "Білірубін прямий", "intl": "Direct Bilirubin", "prep": "Утром натощак"},
    "a_cholestasis":  {"smartlab": "коды 8012, 8030 · Комплекс №77", "synevo": "ГГТ + Лужна фосфатаза", "dila": "ГГТ + Лужна фосфатаза", "intl": "GGT + ALP (Cholestasis Panel)", "prep": "Натощак, без алкоголя 48 ч"},
    "a_liverIdx":     {"smartlab": "ОАК (тромбоцити) + Альбумін", "synevo": "ОАК + Альбумін", "dila": "ОАК + Альбумін", "intl": "CBC (Platelets) + Albumin", "prep": "Утром натощак"},
    "a_crp":          {"smartlab": "С-реактивний білок (СРБ)", "synevo": "СРБ кількісно", "dila": "СРБ кількісно", "intl": "CRP / hs-CRP", "prep": "Вне острой простуды"},
    "a_tsat":         {"smartlab": "Залізо сир. + Трансферин", "synevo": "Залізо + Трансферин", "dila": "Залізо + Трансферин", "intl": "Serum Iron + Transferrin (TSAT)", "prep": "Строго утром натощак, без препаратов Fe"},
    "a_ferritin":     {"smartlab": "Феритин", "synevo": "Феритин", "dila": "Феритин", "intl": "Ferritin", "prep": "Утром натощак"},
    "a_b12b9":        {"smartlab": "Вітамін B12 + Фолієва к-та", "synevo": "Вітамін B12 + Фолієва к-та", "dila": "Вітамін B12 + B9", "intl": "Vitamin B12 + Folate (B9)", "prep": "Натощак, отмена B-витаминов за 2–3 дня"},
    "a_hcy":          {"smartlab": "Гомоцистеїн", "synevo": "Гомоцистеїн", "dila": "Гомоцистеїн", "intl": "Homocysteine (Plasma)", "prep": "Строго натощак 8–12 ч"},
    "a_thyroid":      {"smartlab": "Т4 вільний + АТ-ТПО", "synevo": "fT4 + АТПО", "dila": "Т4 вільн. + АТПО", "intl": "Free T4 + Anti-TPO", "prep": "До приёма левотироксина"},
    "a_ft3":          {"smartlab": "Т3 вільний", "synevo": "fT3", "dila": "Т3 вільний", "intl": "Free T3", "prep": "Утром натощак"},
    "a_lipids":       {"smartlab": "АпоB + Ліпопротеїн(а)", "synevo": "АпоB + Lp(a)", "dila": "АпоB + Ліпопротеїн(а)", "intl": "ApoB + Lipoprotein(a)", "prep": "Натощак 10–12 ч"},
    "a_albCa":        {"smartlab": "Альбумін", "synevo": "Альбумін", "dila": "Альбумін", "intl": "Serum Albumin", "prep": "Утром натощак"},
    "a_creat":        {"smartlab": "Креатинін", "synevo": "Креатинін", "dila": "Креатинін", "intl": "Serum Creatinine (eGFR)", "prep": "Без тяжёлых тренировок и креатина за 24 ч"},
    "a_dao":          {"smartlab": "Діаміноксидаза (DAO)", "synevo": "Активність DAO", "dila": "Діаміноксидаза (DAO)", "intl": "Diamine Oxidase (DAO) Activity", "prep": "Утром натощак"},
    "a_vitd":         {"smartlab": "Вітамін D (25-OH)", "synevo": "25(OH)D загальний", "dila": "Вітамін D (25-OH)", "intl": "25-Hydroxy Vitamin D", "prep": "Отмена высоких доз D за 2–3 дня"},
    "a_ecgElec":      {"smartlab": "Калій + Магній + Кальцій", "synevo": "Електроліти (K, Mg, Ca)", "dila": "Калій, Магній, Кальцій", "intl": "Electrolytes (K, Mg, Ca)", "prep": "Утром натощак"},
    "a_ecgHr":        {"smartlab": "ТТГ + Феритин", "synevo": "ТТГ + Феритин", "dila": "ТТГ + Феритин", "intl": "TSH + Ferritin", "prep": "Утром натощак"},
    "med_metf_b12":   {"smartlab": "Вітамін B12 + Гомоцистеїн", "synevo": "Вітамін B12 + Гомоцистеїн", "dila": "Вітамін B12 + Гомоцистеїн", "intl": "Vitamin B12 + Homocysteine", "prep": "Натощак 8–12 ч"},
    "med_metf_creat": {"smartlab": "Креатинін (розрахунок ШКФ)", "synevo": "Креатинін", "dila": "Креатинін", "intl": "Serum Creatinine (eGFR)", "prep": "Утром натощак"},
    "med_valp_lab":   {"smartlab": "коды 8002, 8007 (АЛТ, АСТ) + ОАК", "synevo": "АЛТ + АСТ + ОАК", "dila": "АЛТ + АСТ + ОАК", "intl": "ALT + AST + CBC (Platelets)", "prep": "Утром натощак"},
    "med_ecg_pq":     {"smartlab": "ЕКГ (12 відведень)", "synevo": "ЕКГ у клініці", "dila": "ЕКГ у клініці", "intl": "12-Lead Resting ECG (PQ/PR)", "prep": "В покое, без кофе за 2 ч"},
    "h_pth":          {"smartlab": "Паратгормон (ПТГ) + Фосфор", "synevo": "ПТГ + Фосфор", "dila": "ПТГ + Фосфор", "intl": "PTH (Intact) + Phosphorus", "prep": "Утром натощак"},
    "h_antiTg":       {"smartlab": "АТ-ТГ (антитіла до ТГ)", "synevo": "АТТГ", "dila": "АТ-ТГ", "intl": "Anti-Thyroglobulin (Anti-TG)", "prep": "Утром натощак"},
    "h_prlTsh":       {"smartlab": "ТТГ (тиреотропний гормон)", "synevo": "ТТГ", "dila": "ТТГ", "intl": "TSH", "prep": "Утром натощак"},
    "h_arrPair":      {"smartlab": "Альдостерон + Ренін (АРС)", "synevo": "Альдостерон-ренінове співвідн.", "dila": "Альдостерон + Ренін", "intl": "Aldosterone / Renin Ratio (ARR)", "prep": "Утром, с учётом схемы от АД"},
    "aa_panel":       {"smartlab": "код 0187 (плазма) / 2968 (сироватка)", "synevo": "Пакет №523 (29 амінокислот)", "dila": "Скринінг амінокислот", "intl": "Plasma Amino Acids Panel (HPLC/MS)", "prep": "Натощак 8–12 ч, плазма — в центральном отделении"},
}

# Общие слова-исключения для одиночных анализов крови
# Патч 1: добавляем костную фракцию/изоферменты в стоп-слова для слагов Смартлаба
# Исключаем изоферменты/фибротест в слагах Smartlab; убираем «щитопод» из стоп-слов Synevo, чтобы не резать АТПО (1001)
# Убираем antitel|antitil из общего списка, чтобы не резать anti_tpo и anti_tg
COMMON_BAD_SLUG = r"kompleks|check-up|paket|skrining|panel|sech[ia]|dobov|kal[u-]|slin|zishkrib|profil|kistkov|kostn|izoferm|fibrotest|biohimiya"
COMMON_BAD_NAME = r"комплекс|пакет|програм|чек-?ап|скринінг|скрінінг|сеч[іаи]|добов|моч[аи]|кал[ау]|слин|електроліт|печінков|нирков|анемі|кардіо|ліпідограм"

# Атомарные тесты: label (короткая подпись), sm_re (слаг Smartlab), name_re (Synevo/DILA)
ATOMIC_TESTS = {
    "hba1c":       {"label": "HbA1c",       "sm_re": r"glikovanij-gemoglobin-hba1c|hba1c", "name_re": r"глікован\w*\s+гемоглобін|гликирован\w*\s+гемоглобин|\bhba1c\b", "bad_name": r"фруктозамін|індекс|homa"},
    "insulin":     {"label": "Інсулін",     "sm_re": r"(?:^|-)insulin(?:$|-)", "name_re": r"(?<!про)(?<!анти)інсулін|(?<!про)(?<!анти)инсулин", "bad_name": r"індекс|homa|антитіл|антител|резистент|с-пептид|c-пептид|проінсулін|проинсулин|глюкоз"},
    "bili_dir":    {"label": "Білір. пр.",  "sm_re": r"bilirubin-pryamij", "name_re": r"білірубін\s+прям|билирубин\s+прям|прям\w*\s+білірубін|прям\w*\s+билирубин", "bad_name": r"загальн|общий|непрям|фракц"},
    "ggt":         {"label": "ГГТ",         "sm_re": r"(?:^|-)(?:ggt|gama-glutamiltransferaza|gamma-glutamiltransferaza)", "name_re": r"гамма-глутаміл|\bггт\b|\bггтп\b|gamma-glutamyl", "bad_name": r"\bалт\b|\bаст\b|альбумін"},
    # Ловим оба порядка слов в слаге Smartlab (fosfataza-luzhna и luzhna-fosfataza)
    "alp":         {"label": "ЛФ",          "sm_re": r"^(?!.*antit).*(?:fosfataza-luzhna|luzhna-fosfataza|fosfataza-shelochnaya|shchelochn)", "name_re": r"лужна\s+фосфатаз|щелочн\w*\s+фосфатаз|\bлф\b", "bad_name": r"кістков|костн|ізоферм|кисл"},
    "cbc":         {"label": "ОАК",         "sm_re": r"zagalnij(?:-rozgornutij)?-analiz-krovi|rozgornutij-analiz-krovi", "name_re": r"загальн\w*\s+(?:розгорнут\w*\s+)?аналіз\s+крові|общ\w*\s+анализ\s+крови", "bad_name": r"ретикулоц|група|коагул|підрахунок|ручний", "prefer": r"31|35|геманалізатор|формулою"},
    "albumin":     {"label": "Альбумін",    "sm_re": r"(?:^|-)albumin(?:$|-)", "name_re": r"\bальбумін\b|\bальбумин\b", "bad_name": r"мікро|преальб|співвідн|соотнош|креатин|кальцій|глобул"},
    "crp":         {"label": "СРБ",         "sm_re": r"s-reaktivnij-bilok|c-reaktivnij-bilok", "name_re": r"[сc]-реактивн\w*\s+б[іе]лок|\bсрб\b", "bad_name": r"якісн|качеств|напівкільк|асло|ревматоїд", "prefer": r"кількісн|количеств"},
    "iron":        {"label": "Залізо",      "sm_re": r"(?:^|-)zalizo(?:$|-(?:sirovatkove|fe))", "name_re": r"\bзалізо\b|\bжелезо\b", "bad_name": r"зззс|зв'язу|связу|латент|насич|феритин|трансферин|негемов|запас|волос|нігт"},
    "transferrin": {"label": "Трансферин",  "sm_re": r"(?:^|-)transferin(?:$|-)", "name_re": r"\bтрансферин\b|\bтрансферрин\b", "bad_name": r"насич|рецептор|карбогідрат|вуглевод|\bcdt\b|дефіцит"},
    "ferritin":    {"label": "Феритин",     "sm_re": r"(?:^|-)feritin(?:$|-)", "name_re": r"\bферитин\b|\bферритин\b", "bad_name": r"анемі"},
    "b12":         {"label": "B12",         "sm_re": r"vitamin-v?b?12|cianokobalamin", "name_re": r"вітамін\s*[bв]12|витамин\s*[bв]12|ціанкобаламін|цианокобаламин", "bad_name": r"активн|голо|фолієв|b9|в9|гомоцист|транскобалам"},
    "folate":      {"label": "Фолат (B9)",  "sm_re": r"foliyeva-kislota|vitamin-v?b?9", "name_re": r"фолієв\w*\s+кисл|фолиев\w*\s+кисл|вітамін\s*[bв]9|\bфолати?\b", "bad_name": r"b12|в12|еритроцит|гомоцист"},
    "hcy":         {"label": "Гомоцистеїн", "sm_re": r"gomocisteyin|gomocistein", "name_re": r"гомоцисте[їи]н|homocysteine", "bad_name": r"поліморфізм|mthfr|фолієв|b12"},
    "ft4":         {"label": "T4 вільн.",   "sm_re": r"t4-vilnij|tiroksin-vilnij", "name_re": r"(?:т4|t4|тироксин)\s*(?:\([^)]+\)\s*)?вільн|вільн\w*\s+(?:т4|t4|тироксин)|ft4", "bad_name": r"загальн|\bт3\b|\bттг\b|антитіл|тиреоглоб"},
    "ft3":         {"label": "T3 вільн.",   "sm_re": r"t3-vilnij|trijodtironin-vilnij", "name_re": r"(?:т3|t3|трийодтиронін)\s+вільн|вільн\w*\s+(?:т3|t3|трийодтиронін)|ft3", "bad_name": r"загальн|реверс|\bт4\b|\bттг\b"},
    # Ловим и АТПО (одна Т, как в Synevo 1001), и АТ-ТПО
    "anti_tpo":    {"label": "АТ-ТПО",      "sm_re": r"atpo|anti-tpo|tireoperoksidaz", "name_re": r"ат-?т?по|anti-?tpo|тиреопероксидаз|пероксидаза\s+щитопод", "bad_name": r"тиреоглоб|ат-?тг|рецептор"},
    "anti_tg":     {"label": "АТ-ТГ",       "sm_re": r"at-?tg|anti-?tg|antitila-do-tireoglobul", "name_re": r"ат-?тг|anti-?tg|до\s+тиреоглобул", "bad_name": r"тиреопероксид|ат-?тпо|рецептор|ультрачутлив"},
    # Отсекаем антитела к рецепторам ТТГ (1108) прямо в регулярке tsh
    "tsh":         {"label": "ТТГ",         "sm_re": r"^(?!.*antit)(?!.*recept).*(?:^|-)(?:ttg|tireotropnij-gormon)(?:$|-)", "name_re": r"тиреотропн\w*\s+гормон|\bттг\b|\btsh\b", "bad_name": r"рецептор|антитіл|\bт4\b|\bт3\b", "prefer": r"високочутлив|ультрачутлив|біотин"},
    # В Smartlab кириллическая «В» транслитерирована как -v (apolipoproteyin-v)
    "apob":        {"label": "АпоB",        "sm_re": r"^(?!.*a-?[12]).*(?:apolipoprote\w*-[bv]|apo-?[bv])(?:$|-)", "name_re": r"аполіпопроте[їи]н\s*[bв]|апо\s*-?\s*[bв]\b|\bapob\b", "bad_name": r"а1|a1|співвідн|/"},
    "lpa":         {"label": "Лп(а)",       "sm_re": r"^(?!.*antit)(?!.*recept).*(?:lipoprote\w*-?a(?:$|-)|lp-?a)", "name_re": r"ліпопроте[їи]н\s*\([aа]\)|липопротеин\s*\([aа]\)|\blp\(a\)", "bad_name": r"висок|низьк|дуже|лпвщ|лпнщ|апо"},
    "creat":       {"label": "Креатинін",   "sm_re": r"(?:^|-)kreatinin(?:$|-)", "name_re": r"\bкреатинін\b|\bкреатинин\b", "bad_name": r"кліренс|клиренс|співвідн|альбумін|швидк|шф|реберга|цистатин|кіназ|фосфокін|мікро|білок|кальцій|фосфор|кортизол|магній|сечовин"},
    "dao":         {"label": "DAO",         "sm_re": r"diaminoksidaz|\bdao\b", "name_re": r"діаміноксидаз|диаминоксидаз|\bdao\b", "bad_name": r"гістамін\s+в\s+сеч"},
    "vitd":        {"label": "Вітамін D",   "sm_re": r"vitamin-d|25-oh|25-gidroksi", "name_re": r"25\s*-\s*\(?oh\)?|25-гідрокси|25-гидрокси|вітамін\s*[dд]\b", "bad_name": r"1,25|1\.25|кальцитріол|кальцій|птг|рецептор"},
    "k":           {"label": "Калій",       "sm_re": r"(?:^|-)kalij(?:$|-)", "name_re": r"\bкалій\b|\bкалий\b", "bad_name": r"натрій|хлор|магній|кальцій|іоніз|йод|еритроц|креатин"},
    "mg":          {"label": "Магній",      "sm_re": r"(?:^|-)magnij(?:$|-)", "name_re": r"\bмагній\b|\bмагний\b", "bad_name": r"калій|кальцій|хлор|еритроц|іоніз|креатин"},
    "ca":          {"label": "Кальцій",     "sm_re": r"kalcij-zagalnij|(?:^|-)kalcij(?:$|-)", "name_re": r"\bкальцій\b|\bкальций\b", "bad_name": r"іоніз|иониз|креатин|фосфор|птг|остео|магній|калій|вітамін", "prefer": r"загальн|общ"},
    "alt":         {"label": "АЛТ",         "sm_re": r"alaninaminotransferaza|(?:^|-)alt(?:$|-)", "name_re": r"аланінамінотрансфер|аланинаминотрансфер|\bалт\b", "bad_name": r"\bаст\b|\bггт\b|білірубін|індекс|де\s*рітіс"},
    "ast":         {"label": "АСТ",         "sm_re": r"aspartataminotransferaza|(?:^|-)ast(?:$|-)", "name_re": r"аспартатамінотрансфер|аспартатаминотрансфер|\bаст\b", "bad_name": r"\bалт\b|\bггт\b|білірубін|індекс|де\s*рітіс"},
    "pth":         {"label": "ПТГ",         "sm_re": r"paratgormon|paratireoyidn", "name_re": r"паратгормон|паратирео[їи]дн|\bптг\b|\bpth\b", "bad_name": r"кальцій|фосфор|вітамін"},
    "phosphorus":  {"label": "Фосфор",      "sm_re": r"(?:^|-)fosfor(?:$|-)", "name_re": r"\bфосфор\b", "bad_name": r"фосфатаз|фосфоліп|кальцій|птг|креатин"},
    "aldosterone": {"label": "Альдостерон", "sm_re": r"(?:^|-)aldosteron(?:$|-)", "name_re": r"\bальдостерон\b", "bad_name": r"ренін|співвідн|індекс|арс"},
    "renin":       {"label": "Ренін",       "sm_re": r"(?:^|-)renin(?:$|-)", "name_re": r"\bренін\b|\bренин\b", "bad_name": r"альдостерон|співвідн|індекс|арс"},
    # Особые позиции (пакеты/комплексы разрешены)
    "arr_ratio":     {"label": "АРС",           "sm_re": r"aldosteron.*renin|renin.*aldosteron", "name_re": r"альдостерон.*ренін|ренін.*альдостерон", "allow_pkg": True},
    "kompleks_77":   {"label": "Комплекс №77",  "sm_re": r"kompleks-77(?:-|$)", "name_re": r"комплекс\s*№?\s*77\b", "allow_pkg": True},
    "aa_plasma":     {"label": "Плазма",        "sm_re": r"aminokislot.*plazm", "name_re": r"амінокислот.*плазм|аминокислот.*плазм", "allow_pkg": True},
    "aa_serum":      {"label": "Сироватка",     "sm_re": r"aminokislot.*sirovat", "name_re": r"амінокислот.*сироват|аминокислот.*сыворот", "allow_pkg": True},
    "aa_synevo_pkg": {"label": "29 АК",         "sm_re": r"never-match", "name_re": r"29\s+амінокислот|пакет\s*№?\s*523", "allow_pkg": True},
    # Фолбэк для Synevo, где прямой билирубин идёт пакетом «Білірубін фракційно» (1090)
    "bili_frac":     {"label": "Білір. фракц.", "sm_re": r"never-match", "name_re": r"білірубін\s+фракційн", "allow_pkg": True},
}

# Рецепты сборки ключей lab_packages.json из атомарных тестов
KEY_RECIPES = {
    "a_hba1c":        ["hba1c"],
    "a_insulin":      ["insulin"],
    "a_biliDir":      ["bili_dir"],
    "a_cholestasis":  ["ggt", "alp"],
    "a_liverIdx":     ["cbc", "albumin"],
    "a_crp":          ["crp"],
    "a_tsat":         ["iron", "transferrin"],
    "a_ferritin":     ["ferritin"],
    "a_b12b9":        ["b12", "folate"],
    "a_hcy":          ["hcy"],
    "a_thyroid":      ["ft4", "anti_tpo"],
    "a_ft3":          ["ft3"],
    "a_lipids":       ["apob", "lpa"],
    "a_albCa":        ["albumin"],
    "a_creat":        ["creat"],
    "a_dao":          ["dao"],
    "a_vitd":         ["vitd"],
    "a_ecgElec":      ["k", "mg", "ca"],
    "a_ecgHr":        ["tsh", "ferritin"],
    "med_metf_b12":   ["b12", "hcy"],
    "med_metf_creat": ["creat"],
    "med_valp_lab":   ["alt", "ast", "cbc"],
    "h_pth":          ["pth", "phosphorus"],
    "h_antiTg":       ["anti_tg"],
    "h_prlTsh":       ["tsh"],
    "h_arrPair":      ["aldosterone", "renin"],
}


def fetch(url, retries=2, timeout=15):
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=timeout, context=CTX) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding", "").lower() == "gzip":
                    raw = gzip.decompress(raw)
                return raw.decode("utf-8", errors="replace")
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                raise
            last_err = e
        except Exception as e:
            last_err = e
        time.sleep(0.5 * (attempt + 1))
    raise last_err


def clean_html_text(raw, drop_chrome=False):
    txt = re.sub(r"<(script|style|noscript|svg)[^>]*>.*?</\1>", " ", raw, flags=re.I | re.S)
    if drop_chrome:
        txt = re.sub(r"<(header|nav|footer)[^>]*>.*?</\1>", " ", txt, flags=re.I | re.S)
    txt = re.sub(r"<[^>]+>", " ", txt)
    return re.sub(r"\s+", " ", html.unescape(txt)).strip()


def pick_best_name_match(catalog, spec):
    """Выбирает лучшее совпадение (code, name) по регексу и штрафует лишние слова."""
    inc_re = re.compile(spec["name_re"], re.I)
    bad_re = re.compile(spec["bad_name"], re.I) if spec.get("bad_name") else None
    pref_re = re.compile(spec["prefer"], re.I) if spec.get("prefer") else None
    allow_pkg = spec.get("allow_pkg", False)

    cands = []
    for code, name in catalog:
        if not inc_re.search(name):
            continue
        if not allow_pkg and re.search(COMMON_BAD_NAME, name, re.I):
            continue
        if bad_re and bad_re.search(name):
            continue
        score = len(name)
        if pref_re and pref_re.search(name):
            score -= 200
        cands.append((score, code, name))
    if not cands:
        return None
    cands.sort(key=lambda x: x[0])
    return cands[0][1]


def extract_smartlab_code(page_html):
    plain = clean_html_text(page_html, drop_chrome=True)
    # 1. Приоритет — код прямо перед «Вид біоматеріалу» (самая надёжная привязка к основной карточке)
    m = re.search(r"\bКод\s+(\d{3,5})\b.{0,220}Вид\s+біоматеріалу", plain, re.I)
    if m:
        return m.group(1)
    # 2. Фолбэк — первый код после H1
    m_h1 = re.search(r"<h1[^>]*>.*?</h1>", page_html, re.I | re.S)
    if m_h1:
        tail = clean_html_text(page_html[m_h1.start():m_h1.start() + 6000])
        m2 = re.search(r"\bКод\s+(\d{3,5})\b", tail, re.I)
        if m2:
            return m2.group(1)
    m3 = re.search(r"\bКод\s+(\d{3,5})\b", plain, re.I)
    return m3.group(1) if m3 else None


def collect_smartlab():
    print("[Smartlab] Загрузка sitemap.xml...")
    sm = fetch("https://smartlab.ua/sitemap.xml", timeout=25)
    locs = [u for u in re.findall(r"<loc>(.*?)</loc>", sm) if "/catalog/full-price/" in u]
    print(f"[Smartlab] URLs в каталоге: {len(locs)}")

    chosen_urls = {}
    for key, spec in ATOMIC_TESTS.items():
        if key == "aa_synevo_pkg":
            continue
        inc_re = re.compile(spec["sm_re"], re.I)
        allow_pkg = spec.get("allow_pkg", False)
        cands = []
        for u in locs:
            slug = u.rstrip("/").split("/")[-1]
            full_low = u.lower()
            if not inc_re.search(slug):
                continue
            # По полному пути режем только разделы комплексов/чек-апов, а остальные стоп-слова проверяем строго по слагу
            if not allow_pkg and (re.search(r"kompleks|check-up", full_low) or re.search(COMMON_BAD_SLUG, slug.lower())):
                continue
            cands.append((len(slug), u))
        if cands:
            cands.sort(key=lambda x: x[0])
            # Берём самый короткий релевантный слаг (и 1 запасной, если в первом не найдётся код)
            chosen_urls[key] = [u for _, u in cands[:2]]

    found = {}
    # Для аминокислот код есть прямо в конце URL (-0187, -2968), но всё равно подтвердим карточкой при возможности
    for key, urls in chosen_urls.items():
        for u in urls:
            try:
                page = fetch(u, timeout=15)
                code = extract_smartlab_code(page)
                if code:
                    found[key] = code
                    break
            except Exception:
                continue
        if key not in found and key in ("aa_plasma", "aa_serum"):
            m = re.search(r"-(\d{4})$", urls[0])
            if m:
                found[key] = m.group(1)

    print(f"[Smartlab] Найдено атомарных кодов: {len(found)}/{len(ATOMIC_TESTS) - 1}")
    return found


def parse_synevo_card(url):
    code = url.rstrip("/").split("/")[-1]
    try:
        # Мягкая пауза, чтобы не триггерить рейт-лимит WAF
        time.sleep(0.15)
        page = fetch(url, retries=2, timeout=12)
    except Exception:
        return None
    # 1. Пробуем достать точное имя из __NEXT_DATA__
    m_nd = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', page, re.S)
    if m_nd:
        try:
            raw_json = m_nd.group(1)
            m_name = re.search(rf'"code"\s*:\s*"{re.escape(code)}"\s*,\s*"name"\s*:\s*"([^"]+)"', raw_json)
            if not m_name:
                m_name = re.search(rf'"name"\s*:\s*"([^"]+)"\s*,\s*"code"\s*:\s*"{re.escape(code)}"', raw_json)
            if m_name:
                return code, m_name.group(1).strip()
        except Exception:
            pass
    # 2. <h1>
    m_h1 = re.search(r"<h1[^>]*>(.*?)</h1>", page, re.I | re.S)
    if m_h1:
        t = clean_html_text(m_h1.group(1))
        if t:
            return code, t
    # 3. <title>
    m_t = re.search(r"<title[^>]*>(.*?)</title>", page, re.I | re.S)
    if m_t:
        t = clean_html_text(m_t.group(1))
        t = re.sub(r"^Аналіз\s+на\s+", "", t, flags=re.I)
        t = re.split(r"[✔️|•]", t)[0].strip()
        if t:
            return code, t
    return None


def _match_synevo_catalog(catalog):
    found = {}
    for key, spec in ATOMIC_TESTS.items():
        if key == "kompleks_77":
            continue
        code = pick_best_name_match(catalog, spec)
        if code:
            found[key] = code
    return found


def collect_synevo(known_atoms=None):
    # Тихий режим: если в кэше уже есть >= 25 кодов, перепроверяем только их (~35 запросов вместо 1500)
    if isinstance(known_atoms, dict) and len(known_atoms) >= 25:
        check_urls = sorted({f"https://www.synevo.ua/tests/{c}" for c in known_atoms.values() if c})
        print(f"[Synevo] Тихий режим: проверяю {len(check_urls)} известных карточек в 3 потока...")
        catalog = []
        with ThreadPoolExecutor(max_workers=3) as ex:
            for res in ex.map(parse_synevo_card, check_urls):
                if res:
                    catalog.append(res)
        found = _match_synevo_catalog(catalog)
        lost = [k for k in known_atoms if k in ATOMIC_TESTS and k not in found]
        if not lost:
            print(f"[Synevo] Все {len(found)} кодов подтверждены без полного обхода.")
            return found
        print(f"[Synevo] Отвалились ключи {lost} — ухожу на полный обход sitemap-0.xml...")

    print("[Synevo] Загрузка sitemap-0.xml...")
    sm = fetch("https://www.synevo.ua/sitemap-0.xml", timeout=20)
    urls = sorted(set(u for u in re.findall(r"<loc>(.*?)</loc>", sm) if re.match(r"^https://www\.synevo\.ua/tests/\d+$", u)))
    print(f"[Synevo] URLs /tests/<id>: {len(urls)} — сканирую в 4 потока с паузой...")

    catalog = []
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = [ex.submit(parse_synevo_card, u) for u in urls]
        for fut in as_completed(futs):
            res = fut.result()
            if res:
                catalog.append(res)

    print(f"[Synevo] Прочитано карточек: {len(catalog)}")
    found = _match_synevo_catalog(catalog)
    print(f"[Synevo] Найдено атомарных кодов: {len(found)}/{len(ATOMIC_TESTS) - 1}")
    return found


def collect_dila():
    print("[DILA] Обход price.html?tab=&page=N&per-page=15...")
    seen = {}
    for p in range(1, 160):
        url = f"https://dila.ua/price.html?tab=&page={p}&per-page=15"
        try:
            page = fetch(url, retries=2, timeout=15)
        except Exception as e:
            print(f"[DILA] Остановка на стр. {p}: {e}")
            break
        links = re.findall(r'<a[^>]+href="https://dila\.ua/program/(\d+)_[^"]+"[^>]*>(.*?)</a>', page, re.I | re.S)
        if not links:
            break
        added = 0
        for code, raw_name in links:
            name = clean_html_text(raw_name)
            if code not in seen and name:
                seen[code] = name
                added += 1
        if added == 0:
            break
        time.sleep(0.08)

    catalog = list(seen.items())
    print(f"[DILA] Собрано позиций из прайса: {len(catalog)}")
    found = {}
    for key, spec in ATOMIC_TESTS.items():
        if key in ("kompleks_77", "aa_synevo_pkg"):
            continue
        code = pick_best_name_match(catalog, spec)
        if code:
            found[key] = code
    print(f"[DILA] Найдено атомарных кодов: {len(found)}/{len(ATOMIC_TESTS) - 2}")
    return found


def format_recipe_value(net, key, atomic_map):
    if key == "aa_panel":
        parts = []
        if net == "smartlab":
            if atomic_map.get("aa_plasma"):
                parts.append(f"код {atomic_map['aa_plasma']} (плазма)")
            if atomic_map.get("aa_serum"):
                parts.append(f"код {atomic_map['aa_serum']} (сироватка)")
            return " / ".join(parts) or None
        if net == "synevo":
            if atomic_map.get("aa_synevo_pkg"):
                return f"пакет №{atomic_map['aa_synevo_pkg']} (29 амінокислот)"
            return None
        if net == "dila":
            if atomic_map.get("aa_plasma"):
                return f"код {atomic_map['aa_plasma']} (плазма)"
            if atomic_map.get("aa_serum"):
                return f"код {atomic_map['aa_serum']} (сироватка)"
            return None

    recipe = KEY_RECIPES.get(key)
    if not recipe:
        return None
    if len(recipe) == 1:
        code = atomic_map.get(recipe[0])
        if not code and key == "a_biliDir" and atomic_map.get("bili_frac"):
            return f"пакет {atomic_map['bili_frac']} (фракційно)"
        return f"код {code}" if code else None

    parts = []
    for atom in recipe:
        code = atomic_map.get(atom)
        if code:
            parts.append(f"{ATOMIC_TESTS[atom]['label']} {code}")
    if len(parts) < len(recipe):
        # Не затираем пару неполной строкой, если не нашёлся один из парных тестов
        return None

    val = ", ".join(parts)
    if key == "a_cholestasis" and net == "smartlab" and atomic_map.get("kompleks_77"):
        val += " · Комплекс №77"
    if key == "h_arrPair" and atomic_map.get("arr_ratio"):
        val += f" · АРС {atomic_map['arr_ratio']}"
    return val


def main():
    existing = {}
    if OUT_FILE.exists():
        try:
            existing = json.loads(OUT_FILE.read_text(encoding="utf-8"))
        except Exception:
            existing = {}

    prev_items = existing.get("items", {})
    prev_synevo_atoms = existing.get("_synevo_atoms", {})
    new_synevo_atoms = dict(prev_synevo_atoms)
    merged_items = {}
    for k, seed in SEED_ITEMS.items():
        merged_items[k] = {**seed, **(prev_items.get(k, {}))}

    collectors = {
        "smartlab": collect_smartlab,
        "synevo": lambda: collect_synevo(prev_synevo_atoms),
        "dila": collect_dila,
    }
    min_required = 12  # предохранитель: если найдено < 12 атомарных тестов — сеть не перезаписываем
    any_updated = False

    for net, fn in collectors.items():
        try:
            atomic_map = fn()
        except Exception as e:
            print(f"[{net}] Ошибка сбора, оставляю прежние данные: {e}")
            continue

        if len(atomic_map) < min_required:
            print(f"[{net}] Предохранитель: найдено только {len(atomic_map)} (< {min_required}), пропускаю перезапись.")
            continue

        # Показываем в логе, какие именно ключи не нашлись (удобно для контроля в GitHub Actions)
        missing = sorted(k for k in ATOMIC_TESTS if k not in atomic_map)
        print(f"[{net}] missing: {missing}")

        if net == "synevo":
            new_synevo_atoms = atomic_map

        any_updated = True
        for key in KEY_RECIPES:
            val = format_recipe_value(net, key, atomic_map)
            if val:
                merged_items[key][net] = val
        aa_val = format_recipe_value(net, "aa_panel", atomic_map)
        if aa_val:
            merged_items["aa_panel"][net] = aa_val

    if not any_updated and OUT_FILE.exists():
        print("Ни одна сеть не прошла порог — оставляю старый lab_packages.json без изменений.")
        return

    # Сравниваем items и кэш Сінево, чтобы не делать пустых коммитов
    if prev_items == merged_items and prev_synevo_atoms == new_synevo_atoms and OUT_FILE.exists():
        print("Коды не изменились — lab_packages.json актуален.")
        return

    payload = {
        "updated": date.today().isoformat(),
        "items": merged_items,
        "_synevo_atoms": new_synevo_atoms,
    }
    OUT_FILE.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Сохранено: {OUT_FILE} ({len(merged_items)} ключей, дата {payload['updated']})")


if __name__ == "__main__":
    main()
