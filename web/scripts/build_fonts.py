#!/usr/bin/env python3
"""Готовит шрифты сайта из пакетов @fontsource-variable (запускается вручную,
результат лежит в public/fonts).

  python3 scripts/build_fonts.py <каталог node_modules/@fontsource-variable>

Что делает:
  * оставляет только нужные символы;
  * делает русские начертания основными: в Sofia Sans по умолчанию болгарская
    кириллица, а русская включается правилом locl, которое часть встроенных
    браузеров не применяет;
  * добавляет знак рубля, которого в гарнитуре нет: буква Р с двумя чертами,
    толщина черт меняется вместе с насыщенностью.

Нужны пакеты fonttools и brotli. Лицензия — SIL OFL 1.1, public/fonts/OFL.txt.
"""
import copy
import pathlib
import sys

from fontTools import subset
from fontTools.ttLib import TTFont
from fontTools.ttLib.tables import ttProgram
from fontTools.ttLib.tables._g_l_y_f import Glyph, GlyphCoordinates
from fontTools.ttLib.tables.TupleVariation import TupleVariation
from fontTools.varLib.instancer import instantiateVariableFont

CYR = [*range(0x410, 0x450), 0x401, 0x451, 0x2116]
LAT = [*range(0x20, 0x7F), 0xA0, 0xAB, 0xBB, 0xA9, 0xB7, 0xD7, 0x2009, 0x2013, 0x2014, 0x2018, 0x2019,
       0x201C, 0x201D, 0x201E, 0x2022, 0x2026, 0x2032, 0x2033]


def russian_forms(font: TTFont) -> None:
    gsub = font["GSUB"].table
    lookups = set()
    for script in gsub.ScriptList.ScriptRecord:
        for lang in script.Script.LangSysRecord:
            if lang.LangSysTag.strip() == "RUS":
                for i in lang.LangSys.FeatureIndex:
                    rec = gsub.FeatureList.FeatureRecord[i]
                    if rec.FeatureTag == "locl":
                        lookups.update(rec.Feature.LookupListIndex)
    mapping = {}
    for i in lookups:
        for st in gsub.LookupList.Lookup[i].SubTable:
            mapping.update(getattr(getattr(st, "ExtSubTable", st), "mapping", {}))
    assert mapping, "no Russian forms in the font"
    for table in font["cmap"].tables:
        for code, name in list(table.cmap.items()):
            if name in mapping:
                table.cmap[code] = mapping[name]


def add_ruble(font: TTFont, src: pathlib.Path) -> None:
    cmap = font.getBestCmap()
    er, ge = cmap[0x420], cmap[0x413]
    if font["glyf"][er].isComposite():  # «Р» — ссылка на латинскую P
        er = font["glyf"][er].components[0].glyphName
    axis = font["fvar"].axes[0]

    def outline(norm: float):
        value = axis.defaultValue + (norm * (axis.maxValue - axis.defaultValue) if norm >= 0 else norm * (axis.defaultValue - axis.minValue))
        inst = instantiateVariableFont(TTFont(src), {"wght": value})
        glyf = inst["glyf"]
        p = list(glyf[er].getCoordinates(glyf)[0])
        g = list(glyf[ge].getCoordinates(glyf)[0])
        top = max(y for _, y in g)
        arm = top - min(y for _, y in g if y > top * 0.6)  # толщина перекладины «Г»
        left = min(x for x, _ in p)
        stem = max(x for x, y in p if y == 0)  # правый край стойки
        bowl = min(y for _, y in p if y > 100)  # низ полукруга
        width = max(x for x, _ in p)
        return p, arm, left, stem, bowl, width

    def bars(norm: float):
        _, arm, left, stem, bowl, width = outline(norm)
        t = arm * 0.86
        out = (stem - left) * 0.35 + 24
        end = left + (width - left) * 0.78
        low = bowl - 34 - t * 0.2
        a = [(left - out, bowl), (left - out, bowl + t), (left + 4, bowl + t), (left + 4, bowl)]
        b = [(left - out, low - t), (left - out, low), (end, low), (end, low - t)]
        return a + b, out

    glyf, gvar, hmtx = font["glyf"], font["gvar"], font["hmtx"]
    base = glyf[er]
    coords, ends, flags = base.getCoordinates(glyf)
    extra, out = bars(0.0)
    shift = round(out * 0.75)
    g = Glyph()
    g.numberOfContours = len(ends) + 2
    pts = [(x + shift, y) for x, y in coords] + [(round(x) + shift, round(y)) for x, y in extra]
    g.coordinates = GlyphCoordinates(pts)
    n = len(coords)
    g.endPtsOfContours = [*ends, n + 3, n + 7]
    g.flags = bytearray([*flags, *[1] * 8])
    g.program = ttProgram.Program()
    g.program.fromBytecode(b"")
    name = "uni20BD"
    glyf[name] = g
    g.recalcBounds(glyf)
    adv, _ = hmtx[er]
    hmtx[name] = (adv + shift, g.xMin)

    variations = []
    for tv in gvar.variations[er]:
        peak = tv.axes["wght"][1]
        moved, _ = bars(peak)
        deltas = [(round(m[0] - e[0]), round(m[1] - e[1])) for m, e in zip(moved, extra)]
        variations.append(TupleVariation(copy.deepcopy(tv.axes), [*tv.coordinates[:-4], *deltas, *tv.coordinates[-4:]]))
    gvar.variations[name] = variations
    font.setGlyphOrder([*font.getGlyphOrder(), name] if name not in font.getGlyphOrder() else font.getGlyphOrder())
    for table in font["cmap"].tables:
        if table.isUnicode():
            table.cmap[0x20BD] = name
    if "HVAR" in font:
        del font["HVAR"]  # ширины берутся из gvar
    font["maxp"].numGlyphs = len(font.getGlyphOrder())


def build(src: pathlib.Path, dst: pathlib.Path, codes: list[int], cyrillic: bool) -> None:
    font = TTFont(src)
    if cyrillic:
        russian_forms(font)
        add_ruble(font, src)
        codes = [*codes, 0x20BD]
    else:
        for table in font["cmap"].tables:
            if 0x2D in table.cmap:
                table.cmap[0x2011] = table.cmap[0x2D]
        codes = [*codes, 0x2011]
    options = subset.Options()
    options.flavor = "woff2"
    options.layout_features = ["kern", "ccmp", "mark", "tnum", "lnum"]
    options.name_IDs = [0, 1, 2, 13, 14]
    options.hinting = False
    s = subset.Subsetter(options)
    s.populate(unicodes=codes)
    s.subset(font)
    font.flavor = "woff2"
    font.save(dst)
    print(f"{dst.name}: {dst.stat().st_size} bytes")


def main() -> None:
    root = pathlib.Path(sys.argv[1])
    out = pathlib.Path(__file__).resolve().parent.parent / "public" / "fonts"
    out.mkdir(parents=True, exist_ok=True)
    for pkg, short in (("sofia-sans", "sofia"), ("sofia-sans-extra-condensed", "sofia-condensed")):
        for part, codes in (("cyrillic", CYR), ("latin", LAT)):
            build(root / pkg / "files" / f"{pkg}-{part}-wght-normal.woff2", out / f"{short}-{part}.woff2", codes, part == "cyrillic")
    (out / "OFL.txt").write_bytes((root / "sofia-sans" / "LICENSE").read_bytes())


if __name__ == "__main__":
    main()
