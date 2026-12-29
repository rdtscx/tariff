/* 柱状图优化预览 · 可直接改数据复用的渲染与交互源码
 * ─────────────────────────────────────────────────────────────────────
 * 数据来自站点仓库 data/history.json 按日汇总的真实条数
 * （本站建立日 2026-11-25 起至 2026-12-23，全量 29 天逐日映射）：
 *   add = 当日各省 added 之和，del = 当日各省 removed 之和，
 *   plan = 当日上架/下架业务中「资费套餐类」业务条数，samples = 真实业务名示例；
 *   FUTURE = 历史明细里标注的未来预计上线日期与其预计上架条数。
 * 改 DATA / FUTURE / TODAY 即可复用到任意站点或日期段。
 * 优化点：① 槽位最小宽度 ② 横向滚动+渐隐 ③ 斑马底纹+周一虚线
 *        ④ 柱顶数值+日号单行+年月区间标注+今天高亮 ⑤ 预计上线独立分组
 *        ⑥ 全量范围（建站日起随意滑动）+ 年月分段与跨年醒目下方标注
 *        另：带阻尼的拖拽/惯性/边缘回弹，柱体交错生长与分层淡入动画。
 */
(function () {
  'use strict';

  /* ══════════ ① 可直接修改的数据 ══════════ */
  const DATA = [
    { day:'2026-11-25', add:21, del:0,    plan:9,    samples:['20元100GB抖音头条定向流量（12个月）','10元60GB抖音头条定向流量（12个月）'] },
    { day:'2026-11-26', add:67, del:59,   plan:107,  samples:['50元流量包优惠','30元流量包优惠'] },
    { day:'2026-11-27', add:31, del:21,   plan:33,   samples:['办业务享价值30元AI豆券优惠','【流量】20元40GB方案'] },
    { day:'2026-11-28', add:17, del:76,   plan:79,   samples:['济源流量王60元档预存入网','济源低消119元-全家享预存入网'] },
    { day:'2026-11-29', add:1,  del:32,   plan:31,   samples:['福小伴AI银发手机会员50元档_预存（36个月）','预存话费30元-每月返还10元-3个月'] },
    { day:'2026-11-30', add:86, del:265,  plan:185,  samples:['咪咕篮球通年包特惠298元','咪咕视频钻石叠加TV尊享会员包月10元'] },
    { day:'2026-12-01', add:110,del:111,  plan:109,  samples:['2026年柳州市城中区人民法院法务通资费优惠活动-24个月-当月生效','2026年柳州市柳北区人民法院法务通资费优惠活动-24个月-当月生效'] },
    { day:'2026-12-02', add:57, del:25,   plan:45,   samples:['10元云电脑业务活动','70元720GB抖音快手定向包（2年）'] },
    { day:'2026-12-03', add:38, del:1782, plan:1609, samples:['云手机Nano套餐尝鲜版周卡','办宽带享108元话费优惠（低占）（26）'] },
    { day:'2026-12-04', add:33, del:100,  plan:75,   samples:['26版升档享100G流量200分钟语音79元档-B版','惠升239元5G-A（优惠40元/月，36期）'] },
    { day:'2026-12-05', add:6,  del:1661, plan:1543, samples:['【专】副卡优惠9元-12个月','【专】副卡优惠9元-24个月'] },
    { day:'2026-12-06', add:6,  del:13,   plan:12,   samples:['30元300M宽带包月优惠30元，优惠期24个月','续费-骑士版69元（优惠10元/月，36个月）'] },
    { day:'2026-12-07', add:71, del:34,   plan:59,   samples:['优享全家享99元直降30元','优享全家享99元直降20元'] },
    { day:'2026-12-08', add:58, del:43,   plan:39,   samples:['一嗨ehi租车35元无门槛优惠券（优惠）','一嗨ehi租车30元无门槛优惠券（优惠）'] },
    { day:'2026-12-09', add:62, del:15,   plan:46,   samples:['【个性】回馈20元话费2个月G','办40元300M宽带补贴话费（漳平专属）1'] },
    { day:'2026-12-10', add:73, del:34,   plan:61,   samples:['定额折扣40元（爱心版）-限58和99','中国移动云盘7天5GB流量权益次包-话费版'] },
    { day:'2026-12-11', add:30, del:25,   plan:25,   samples:['惠巴渝豪华会员10元档','惠巴渝豪华会员30元档'] },
    { day:'2026-12-12', add:0,  del:7,    plan:1,    samples:['全省129元任我用套餐每月折扣80元，12个月'] },
    { day:'2026-12-13', add:17, del:345,  plan:253,  samples:['A【FTTR】50元千兆FTTR优惠10元36月','A【FTTR】40元FTTR优惠10元36月'] },
    { day:'2026-12-14', add:37, del:27,   plan:34,   samples:['套餐升档享语音5档24个月','套餐升档享语音4档24个月'] },
    { day:'2026-12-15', add:34, del:172,  plan:159,  samples:['警务通类专属营销活动45元档-24个月（立即生效）','【宜】99元土货特色权益包（次包）'] },
    { day:'2026-12-16', add:62, del:93,   plan:98,   samples:['和教育-精准课堂会员AI版20元月包','六安2026年银发校园守护套餐（5元）'] },
    { day:'2026-12-17', add:58, del:140,  plan:114,  samples:['30元50G共享流量包（1档）','50元100G共享流量包（1档）'] },
    { day:'2026-12-18', add:80, del:50,   plan:115,  samples:['二宽-爱家光网安装调测费599元（一次性）','警务通营销活动45元档-24个月（次月生效）'] },
    { day:'2026-12-19', add:93, del:220,  plan:172,  samples:['亲情共享语音30天包-200元2500分钟','亲情共享语音30天包-100元1000分钟'] },
    { day:'2026-12-20', add:0,  del:47,   plan:37,   samples:['5G-A高铁尊享服务体验包','康养守护共享D包（24000元）1档'] },
    { day:'2026-12-21', add:22, del:96,   plan:68,   samples:['1个月50GB咪咕畅玩定向流量包—50元档AI豆','1个月流量组合包—150元档AI豆'] },
    { day:'2026-12-22', add:32, del:284,  plan:233,  samples:['1GB全国通用流量权益30日包','全球通超级家套餐家庭短号首月减免'] },
    { day:'2026-12-23', add:3,  del:54,   plan:35,   samples:['智能语音服务包(本地壹2元档)(超市)','智能语音服务包(移动高清IPTV融合版壹2元档)(超市)'] }
  ];
  const FUTURE = [
    { day:'2026-12-24', pre:1 }, { day:'2026-12-25', pre:1 },
    { day:'2026-12-29', pre:3 }, { day:'2026-12-31', pre:4 },
    { day:'2027-01-22', pre:2 }, { day:'2027-12-01', pre:6 }
  ];
  const TODAY = '2026-12-23';

  /* ══════════ ② 版式常量（对应优化思路 1） ══════════ */
  const C = { add:'#0ea47c', del:'#e11d48',
              addHi:'#065f46', delHi:'#9f1239',
              pre:'#2563eb', preTxt:'#1d4ed8',
              muted:'#7c8aa5', grid:'#e7ebf2',
              zebra:'#f5f8ff', week:'#cdd8ea', today:'#2f6bff', todaybg:'#eef4ff',
              futbg:'rgba(37,99,235,.045)', ax:'#3a4a66' };
  const mobile = document.body.dataset.view === 'mobile';
  const MIN_SLOT = mobile ? 46 : 48;          /* 桌面 48px / 手机 46px */
  const PL = mobile ? 32 : 40, PR = mobile ? 8 : 12, PT = mobile ? 22 : 34;
  const PH = mobile ? 190 : 420;              /* 绘图区高度 */
  const AX = mobile ? 100 : 112;               /* 日号行 + 年月分段标签 + 粘性区间 */
  const H = PT + PH + AX, BASE = PT + PH;
  const GROUP_GAP = mobile ? 30 : 56;
  const FS_NUM = mobile ? 11.5 : 14, FS_AX = mobile ? 12 : 15, FS_AY = mobile ? 11 : 13;
  const esc = s => String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const all = DATA.map(o => ({ day:o.day, add:o.add, del:o.del, future:false }))
    .concat(FUTURE.map(f => ({ day:f.day, add:f.pre, del:0, future:true })));
  /* __TREND_V40_ACTUAL 实际高度线性刻度：柱高与实际条数严格成正比 */
  function actualScale(v){
    const m = Math.max(1, Number(v) || 1);
    const raw = m / 4, p = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10));
    let step = 1 * p;
    if (raw > 1 * p) step = 2 * p;
    if (raw > 2 * p) step = 5 * p;
    if (raw > 5 * p) step = 10 * p;
    if (step < 1) step = 1;
    const top = Math.max(step, Math.ceil(m / step - 1e-9) * step);
    const ticks = []; for (let t = 0; t <= top + step * 0.001; t += step) ticks.push(Math.round(t));
    return { max:top, ticks, step, frac:n => Math.max(0, Math.min(1, Math.max(0, Number(n) || 0) / top)) };
  }
  const SCALE = actualScale(Math.max(...all.map(o => Math.max(o.future ? 0 : o.add, o.del))));
  const yOf = v => BASE - PH * SCALE.frac(v);
  /* 全量范围下限制逐列交错延迟，避免几十列时最后几列迟迟不入场 */
  const dly = (k, base, step) => base + Math.min(k, 26) * step;
  let positioned = false;

  /* ══════════ ③ 渲染 ══════════ */
  function render() {
    const sc = document.getElementById('chartScroll');
    const keep = sc.scrollLeft;
    const avail = sc.clientWidth || (mobile ? 326 : 1400);
    /* 槽位固定最小宽度：桌面容器够宽时均分放大，手机恒 46px；
       天数增加只增加总宽，不再挤压每列 */
    const slot = mobile ? MIN_SLOT : Math.max(MIN_SLOT, (avail - PL - PR) / DATA.length);
    const bw = slot * 0.28, gap = slot * 0.11;   /* 柱宽 / 双柱间距，留白比例恒定 */
    const histW = DATA.length * slot;
    const futW = FUTURE.length ? GROUP_GAP + FUTURE.length * slot : 0;
    const W = PL + histW + futW + PR;
    const cx = i => PL + slot * (i + 0.5);
    const xAt = k => PL + (k < DATA.length ? k * slot : histW + GROUP_GAP + (k - DATA.length) * slot);
    let s = '';

    /* ③-a 隔日浅色斑马底纹 + 周一淡虚线分隔 */
    all.forEach((o, k) => {
      const x = xAt(k);
      if (k % 2 === 0) {
        s += `<rect class="t-zebra" x="${x.toFixed(1)}" y="${PT}" width="${slot.toFixed(1)}" height="${PH}" fill="${C.zebra}" style="animation-delay:${dly(k,0,22)}ms"/>`;
      }
      const dow = new Date(o.day + 'T00:00:00').getDay();
      if (dow === 1 && x > PL) {
        s += `<line class="t-week" x1="${x.toFixed(1)}" y1="${PT}" x2="${x.toFixed(1)}" y2="${BASE}" stroke="${C.week}" stroke-width="1" stroke-dasharray="3 5" style="animation-delay:${dly(k,120,16)}ms"/>`;
      }
    });

    /* ③-b 网格与 Y 轴实际数量线性刻度（0 起均匀等距） */
    SCALE.ticks.forEach((tv, k) => {
      const yy = yOf(tv);
      s += `<line class="t-grid" x1="${PL}" y1="${yy.toFixed(1)}" x2="${(W-PR).toFixed(1)}" y2="${yy.toFixed(1)}" stroke="${C.grid}" stroke-width="1" style="animation-delay:${dly(k,0,55)}ms"/>`
         + `<text class="t-ax" x="${PL-7}" y="${(yy+4).toFixed(1)}" font-size="${FS_AY}" font-weight="600" fill="${C.muted}" text-anchor="end">${tv}</text>`;
    });

    /* ③-c 今天列高亮 + 小标签（替代三角） */
    DATA.forEach((o, i) => {
      if (o.day !== TODAY) return;
      const x = xAt(i);
      s += `<rect class="t-todaybg" x="${x.toFixed(1)}" y="${PT}" width="${slot.toFixed(1)}" height="${PH+AX-8}" fill="${C.todaybg}" opacity=".8"/>`;
      const labW = mobile ? 30 : 38, labH = mobile ? 15 : 19, ly = PT - labH - 4;
      s += `<g class="t-todaylab"><rect x="${(cx(i)-labW/2).toFixed(1)}" y="${ly}" width="${labW}" height="${labH}" rx="6" fill="${C.today}"/>`
         + `<text x="${cx(i).toFixed(1)}" y="${ly+labH*0.72}" font-size="${mobile?9:11}" font-weight="800" fill="#fff" text-anchor="middle">今天</text></g>`;
    });

    /* ③-d 未来「预计上架」分组：浅蓝底 + 虚线分隔 + 蓝色标签色小标题 */
    if (FUTURE.length) {
      const gx = PL + histW + GROUP_GAP / 2, fx0 = PL + histW + GROUP_GAP;
      s += `<rect class="t-futbg" x="${fx0.toFixed(1)}" y="${PT}" width="${(FUTURE.length*slot).toFixed(1)}" height="${PH}" fill="${C.futbg}"/>`
         + `<line class="t-group" x1="${gx.toFixed(1)}" y1="${PT}" x2="${gx.toFixed(1)}" y2="${BASE+AX-10}" stroke="${C.week}" stroke-width="1.2" stroke-dasharray="4 5"/>`
         + `<text class="t-group-title t-group" x="${(gx+8).toFixed(1)}" y="${PT+12}" style="fill:${C.preTxt}">预计上架 · ${FUTURE.length} 天</text>`;
    }

    /* ③-e 未来蓝柱（预计上架） / 历史绿红双柱；>1000 深绿深红；实际高度线性刻度 */
    let bars = '', vals = '';
    const BIG = 1000;
    all.forEach((o, k) => {
      const x = xAt(k), cc = x + slot / 2, xA = cc - bw - gap / 2, xD = cc + gap / 2;
      const delay = dly(k, 90, 34);
      const pairs = o.future
        ? [[o.add, cc - bw*0.62, bw*1.24, C.pre, C.preTxt, '预计上架', '.94']]
        : [[o.add, xA, bw, o.add > BIG ? C.addHi : C.add, o.add > BIG ? C.addHi : C.add, '上架', '1'],
           [o.del, xD, bw, o.del > BIG ? C.delHi : C.del, o.del > BIG ? C.delHi : C.del, '下架', '1']];
      pairs.forEach(([v, bx, bwi, col, tcol, label, op], pi) => {
        if (v > 0) {
          bars += `<rect class="t-bar" x="${bx.toFixed(1)}" y="${yOf(v).toFixed(1)}" width="${bwi.toFixed(1)}" height="${(BASE-yOf(v)).toFixed(1)}" rx="${mobile?2.5:3.5}" fill="${col}" opacity="${op}" style="animation-delay:${delay}ms"><title>${o.day} ${label} ${v}</title></rect>`;
          vals += `<text class="t-val" x="${(bx+bwi/2).toFixed(1)}" y="${(yOf(v)-7).toFixed(1)}" font-size="${FS_NUM}" font-weight="800" fill="${tcol}" text-anchor="middle" style="animation-delay:${delay+220}ms">${v}</text>`;
        } else if (pi === 0 && !o.future) {
          vals += `<text class="t-val" x="${(bx+bwi/2).toFixed(1)}" y="${BASE-6}" font-size="${FS_NUM-2}" font-weight="700" fill="${C.muted}" text-anchor="middle" style="animation-delay:${delay+220}ms">0</text>`;
        }
      });
    });

    /* ③-f 日期只留日号一行 */
    let axis = '';
    all.forEach((o, k) => {
      const d = Number(o.day.slice(8, 10)), isToday = o.day === TODAY;
      axis += `<text class="t-ax" x="${(xAt(k)+slot/2).toFixed(1)}" y="${BASE+(mobile?21:25)}" font-size="${FS_AX}" font-weight="${isToday?'800':'700'}" fill="${isToday?C.today:C.ax}" text-anchor="middle" style="animation-delay:${dly(k,180,20)}ms">${d}</text>`;
    });

    /* ⑥ 年月分段标注：按 YYYY-MM 分组（历史/预计上线各自独立成段），
       在日号下方逐段标注完整「YYYY年M月」；未来与跨年段蓝底醒目，跨年处加竖向虚线，
       单列窄段交错两行避免遮挡。滑动时随列移动，下方标注始终明确。 */
    const segs = [];
    let prevYY = '';
    all.forEach((o, k) => {
      const mk = o.day.slice(0, 7), q = segs[segs.length - 1];
      if (!q || q.mk !== mk || q.future !== o.future) segs.push({ mk, k0:k, k1:k, future:o.future });
      else q.k1 = k;
    });
    const LAB_H = mobile ? 17 : 20, LAB_Y = BASE + (mobile ? 32 : 38);
    segs.forEach((g, gi) => {
      const x0 = xAt(g.k0), x1 = xAt(g.k1) + slot;
      const yy = g.mk.slice(0, 4), mm = Number(g.mk.slice(5, 7));
      const cross = prevYY !== '' && yy !== prevYY, emph = g.future || cross;
      const lw = Math.min(mobile ? 92 : 104, Math.max(mobile ? 62 : 72, x1 - x0));
      const cc2 = Math.min(W - PR - lw/2, Math.max(PL + lw/2, (x0 + x1)/2));
      const ly = LAB_Y + (gi % 2 ? LAB_H + 3 : 0);
      axis += `<g class="t-monthlab${cross ? ' cross' : (emph ? ' emph' : '')}" data-mk="${g.mk}" data-k0="${g.k0}" data-k1="${g.k1}" style="animation-delay:${dly(g.k0,360,18)}ms">`
        + `<rect x="${(cc2-lw/2).toFixed(1)}" y="${ly}" width="${lw.toFixed(1)}" height="${LAB_H}" rx="${LAB_H/2}"/>`
        + `<text x="${cc2.toFixed(1)}" y="${(ly+LAB_H*0.72).toFixed(1)}" text-anchor="middle">${yy}年${mm}月</text></g>`;
      if (cross) {
        axis += `<line class="t-yearline" x1="${x0.toFixed(1)}" y1="${PT}" x2="${x0.toFixed(1)}" y2="${BASE+AX-12}" stroke="${C.today}" stroke-width="1.4" stroke-dasharray="5 4" opacity=".45"/>`;
      }
      prevYY = yy;
    });
    /* __TREND_V13_RANGE 粘性视口区间：随滑动按列精确显示当前可见「年月日」区间，跨年蓝底白字 */
    axis += `<g id="rangeLabel" class="t-range" style="animation-delay:420ms">`
      + `<rect x="0" y="${H-(mobile?26:29)}" width="0" height="${mobile?20:23}" rx="10"/>`
      + `<text x="0" y="${H-(mobile?11:13)}" text-anchor="middle"></text></g>`;

    /* ③-g 每列透明热区：点击查看当日业务与资费套餐 */
    let hits = '';
    all.forEach((o, k) => {
      hits += `<rect class="t-hit" data-idx="${k}" x="${xAt(k).toFixed(1)}" y="${PT}" width="${slot.toFixed(1)}" height="${H-PT}"><title>${o.day} · 点击查看当日业务与资费套餐</title></rect>`;
    });

    /* __TREND_V13_RANGE：缓存每列中心，供粘性标注按列二分精确判定可见首末日 */
    sc.__trendGeo = all.map((o, k) => ({ d:o.day, c:xAt(k) + slot / 2 }));
    sc.innerHTML = `<svg id="chartSvg" width="${W.toFixed(1)}" height="${H}" viewBox="0 0 ${W.toFixed(1)} ${H}" role="img" aria-label="每日总上下线业务趋势柱状图，自本站建立日起全量映射，可左右滑动查看其他日期">`
      + s + bars + vals + axis + hits + '</svg><div class="fade-right" id="fadeRight"></div>';
    /* __TREND_V14_OPEN_TODAY：打开即定位到 TODAY 列并居中（左右均可滑动）；无该列回退最右 */
    const maxL = Math.max(0, sc.scrollWidth - sc.clientWidth);
    const ti = DATA.findIndex(o => o.day === TODAY);
    const openGoal = ti >= 0 ? (xAt(ti) + slot/2 - (sc.clientWidth || window.innerWidth)/2) : maxL;
    sc.scrollLeft = positioned ? keep : Math.max(0, Math.min(maxL, openGoal));
    positioned = true;
    /* __TREND_V15_SMOOTH：SVG 重建后缓存滚动所需 DOM/几何与上次状态，滚动帧只在变化时写入 */
    const rg = sc.querySelector('#rangeLabel');
    sc.__trendRefs = {
      f: document.getElementById('fadeRight'), svg: sc.querySelector('svg'),
      g: rg, bg: rg ? rg.querySelector('rect') : null, tx: rg ? rg.querySelector('text') : null,
      months: Array.prototype.map.call(sc.querySelectorAll('.t-monthlab'), el => ({
        el, k0:+el.getAttribute('data-k0'), k1:+el.getAttribute('data-k1'), cur:false
      }))
    };
    sc.__trendLast = { fade:'', scrolled:null, txt:'', cls:'', x:'', w:'', txX:'', fs:'', ki:-1 };
    /* __TREND_V15_SMOOTH：兜底释放已播完的一次性入场动画（旧元素判定，重绘不误伤新动画） */
    const animEls = Array.prototype.slice.call(sc.querySelectorAll(
      '.t-zebra,.t-week,.t-grid,.t-group,.t-ax,.t-bar,.t-val,.t-todaylab,.t-monthlab,.t-yearline,.t-range'));
    setTimeout(() => {
      animEls.forEach(el => { if (el.style && sc.contains(el)) el.style.animation = 'none'; });
    }, 1600);
    updateFade(sc);
    attachHits(sc);
    return sc;
  }

  /* ══════════ ④ 当日信息卡（上下架业务 + 资费套餐） ══════════ */
  function attachHits(sc) {
    const card = document.getElementById('dayInfo');
    const svg = sc.querySelector('svg');
    svg.addEventListener('click', e => {
      const r = e.target.closest ? e.target.closest('.t-hit') : null;
      if (!r) return;
      const k = Number(r.getAttribute('data-idx'));
      const hist = k < DATA.length, o = hist ? DATA[k] : FUTURE[k-DATA.length];
      const day = o.day;
      document.getElementById('diTitle').textContent = day + (hist ? ' 当日业务' : ' 预计上线');
      document.getElementById('diAdd').textContent = hist ? o.add : o.pre;
      document.getElementById('diDel').textContent = hist ? o.del : '—';
      document.getElementById('diPlan').textContent = hist ? o.plan : '—';
      const sm = document.getElementById('diSamples');
      sm.innerHTML = hist && o.samples && o.samples.length
        ? '<div class="di-t">资费套餐业务示例</div>' + o.samples.map(n => `<div class="di-s">· ${esc(n)}</div>`).join('')
        : '<div class="di-t">历史明细中标注该日预计上架的业务</div><div class="di-s">左右滑动查看其他日期的上下架业务与资费套餐</div>';
      card.classList.add('on');
    });
    const x = document.getElementById('diX');
    if (x) x.addEventListener('click', () => card.classList.remove('on'));
  }

  /* ══════════ ⑤ 阻尼滚动：拖拽阻力 + 惯性衰减 + 边缘回弹 ══════════ */
  function updateFade(sc) {
    const R = sc.__trendRefs, S = sc.__trendLast;
    if (!R || !S) return;
    /* __TREND_V15_SMOOTH：只在状态变化时写 class，滚动帧不触发样式重算 */
    const hidden = sc.scrollLeft >= sc.scrollWidth - sc.clientWidth - 2;
    if (S.fade !== hidden && R.f) { R.f.classList.toggle('hidden', hidden); S.fade = hidden; }
    const scrolled = sc.scrollLeft > 4;
    if (S.scrolled !== scrolled) { sc.classList.toggle('scrolled', scrolled); S.scrolled = scrolled; }
    updateRange(sc);
  }
  /* __TREND_V13_RANGE 粘性年月日标注：按列中心二分取视口内首末日，滑动时按列步进更新；
     同年同月省略重复前缀、跨年两侧完整年份并醒目强调，同时点亮当前年月分段标签。
     __TREND_V15_SMOOTH：DOM 引用与上次状态缓存，滚动帧只在真正变化时写入。 */
  function updateRange(sc) {
    const R = sc.__trendRefs, S = sc.__trendLast;
    if (!R || !S) return;
    const g = R.g, bg = R.bg, tx = R.tx;
    if (!g || !bg || !tx) return;
    const geo = sc.__trendGeo;
    if (!geo || !geo.length) return;
    const L = sc.scrollLeft, vw = sc.clientWidth || window.innerWidth, Rr = L + vw;
    /* 列中心落在视口内才算可见：二分找首末索引，避免边缘半露列造成月份误判 */
    let lo = 0, hi = geo.length, m;
    while (lo < hi) { m = (lo + hi) >> 1; if (geo[m].c < L) lo = m + 1; else hi = m; }
    const i0 = lo;
    lo = 0; hi = geo.length;
    while (lo < hi) { m = (lo + hi) >> 1; if (geo[m].c <= Rr) lo = m + 1; else hi = m; }
    const i1 = lo - 1;
    if (i1 < i0) return;
    const a = geo[i0].d, b = geo[i1].d;
    const full = d => `${d.slice(0,4)}年${Number(d.slice(5,7))}月${Number(d.slice(8,10))}日`;
    const md = d => `${Number(d.slice(5,7))}月${Number(d.slice(8,10))}日`;
    const cross = a.slice(0,4) !== b.slice(0,4);
    let txt;
    if (i0 === i1) txt = full(a);
    else if (cross) txt = full(a) + ' — ' + full(b);
    else if (a.slice(0,7) === b.slice(0,7))
      txt = `${a.slice(0,4)}年${Number(a.slice(5,7))}月${Number(a.slice(8,10))}日 — ${Number(b.slice(8,10))}日`;
    else txt = `${a.slice(0,4)}年${md(a)} — ${md(b)}`;
    /* 当前视口中心所在的年月分段标签轻微加亮，与下方标签精准对应 */
    const mid = L + vw / 2;
    let ki = i0;
    while (ki + 1 <= i1 && Math.abs(geo[ki + 1].c - mid) < Math.abs(geo[ki].c - mid)) ki++;
    if (S.ki !== ki) {
      Array.prototype.forEach.call(R.months, mm => {
        const cls = mm.el.getAttribute('class') || '', has = cls.indexOf(' cur') >= 0;
        const want = (ki >= mm.k0 && ki <= mm.k1);
        if (has !== want) mm.el.setAttribute('class', want ? cls + ' cur' : cls.replace(/\s*cur/g, ''));
        mm.cur = want;
      });
      S.ki = ki;
    }
    /* 按字符宽度估算（汉字 1em / 数字与符号约 .58em），长文本自动缩小字号防溢出 */
    let em = 0;
    for (const ch of txt) em += /[\u4e00-\u9fa5]/.test(ch) ? 1 : 0.58;
    const w = Math.min(vw - 16, Math.max(mobile ? 96 : 120, em * (mobile ? 10.5 : 12) + 22));
    const cc = L + vw / 2;
    const fs = Math.max(9, Math.min(mobile ? 11.5 : 12, (w - 18) / em));
    /* __TREND_V15_SMOOTH：逐项比对，只有变化才落到 DOM */
    const cls2 = 't-range' + (cross ? ' cross' : '');
    const bx = (cc - w/2).toFixed(1), bw2 = w.toFixed(1), txX = cc.toFixed(1), fsx = fs.toFixed(1) + 'px';
    if (S.cls !== cls2) { g.setAttribute('class', cls2); S.cls = cls2; }
    if (S.x !== bx) { bg.setAttribute('x', bx); S.x = bx; }
    if (S.w !== bw2) { bg.setAttribute('width', bw2); S.w = bw2; }
    if (S.txX !== txX) { tx.setAttribute('x', txX); S.txX = txX; }
    if (S.fs !== fsx) { tx.style.fontSize = fsx; S.fs = fsx; }
    if (S.txt !== txt) { tx.textContent = txt; S.txt = txt; }
  }
  function attachDamped(sc) {
    const FRICTION = 0.93, DRAG = 0.86, EDGE = 0.32;
    let down = false, sx = 0, sl = 0, lx = 0, lt = 0, v = 0, raf = 0, rubber = 0, spring = 0;
    const maxL = () => Math.max(0, sc.scrollWidth - sc.clientWidth);
    /* __TREND_V15_SMOOTH：橡皮筋位移未变化时不写 transform，避免滚动帧重复触发 SVG 层合成 */
    let lastR = null;
    const setRubber = r => {
      rubber = r;
      if (lastR !== null && Math.abs(lastR - r) < 0.01) return;
      lastR = r;
      const svg = (sc.__trendRefs && sc.__trendRefs.svg) || sc.querySelector('svg');
      if (svg) svg.style.transform = `translateX(${r.toFixed(2)}px)`;
    };
    const stop = () => { cancelAnimationFrame(raf); cancelAnimationFrame(spring); raf = spring = 0; };
    function glide() {
      /* 惯性：速度按阻尼系数逐帧衰减，抵达边缘时弹性回弹 */
      if (Math.abs(v) < 0.02 && Math.abs(rubber) < 0.3) { setRubber(0); return; }
      let next = sc.scrollLeft - v * 16;
      if (next < 0) { setRubber(Math.max(-46, (0 - next) * EDGE * -1)); next = 0; }
      else if (next > maxL()) { setRubber(Math.min(46, (next - maxL()) * EDGE)); next = maxL(); }
      else setRubber(0);
      sc.scrollLeft = next; v *= FRICTION;
      raf = requestAnimationFrame(glide);
    }
    function rebound() {
      if (Math.abs(rubber) < 0.3) { setRubber(0); return; }
      setRubber(rubber * 0.84);
      spring = requestAnimationFrame(rebound);
    }
    sc.addEventListener('pointerdown', e => {
      if (e.pointerType === 'touch') return;   /* 触屏保留原生惯性 + overscroll-behavior 阻尼 */
      down = true; stop(); v = 0; sx = lx = e.clientX; sl = sc.scrollLeft; lt = performance.now();
      sc.classList.add('dragging');
      try { sc.setPointerCapture(e.pointerId); } catch (err) {}
    });
    sc.addEventListener('pointermove', e => {
      if (!down) return;
      const now = performance.now(), dt = Math.max(1, now - lt);
      const dx = (e.clientX - lx) * DRAG;      /* 拖拽阻力，滑动有「重量感」 */
      let target = sc.scrollLeft - dx;
      if (target < 0) { setRubber(Math.max(-46, target * EDGE)); target = 0; }
      else if (target > maxL()) { setRubber(Math.min(46, (target - maxL()) * EDGE)); target = maxL(); }
      else setRubber(0);
      sc.scrollLeft = target;
      v = v * 0.72 + (dx / dt) * 0.28;
      lx = e.clientX; lt = now;
    });
    const up = () => {
      if (!down) return;
      down = false; sc.classList.remove('dragging');
      if (Math.abs(rubber) > 0.4) rebound(); else glide();
    };
    sc.addEventListener('pointerup', up);
    sc.addEventListener('pointercancel', up);
    sc.addEventListener('lostpointercapture', up);
    /* 滚轮/触控板：目标值低通逼近，形成阻尼跟随而非瞬移 */
    let goal = null;
    sc.addEventListener('wheel', e => {
      const d = Math.abs(e.deltaX) > Math.abs(e.deltaY) ? e.deltaX : e.deltaY;
      if (!d) return;
      e.preventDefault();
      goal = Math.max(0, Math.min(maxL(), (goal === null ? sc.scrollLeft : goal) + d * 0.85));
      if (raf) return;
      const step = () => {
        const diff = goal - sc.scrollLeft;
        if (Math.abs(diff) < 0.6) { sc.scrollLeft = goal; goal = null; raf = 0; return; }
        sc.scrollLeft += diff * 0.18;
        raf = requestAnimationFrame(step);
      };
      raf = requestAnimationFrame(step);
    }, { passive: false });
    /* __TREND_V15_SMOOTH：scroll 与惯性/滚轮写入合并为每帧一次回调 */
    let scrollRaf = 0;
    sc.addEventListener('scroll', () => {
      if (scrollRaf) return;
      scrollRaf = requestAnimationFrame(() => { scrollRaf = 0; updateFade(sc); });
    }, { passive: true });
  }

  function init() {
    if (/[?&]static=1/.test(location.search)) document.body.classList.add('no-anim');
    const sc = render();
    /* __TREND_V15_SMOOTH：一次性入场动画完整播完后释放动画对象（终态一致、观感不变），
       无限动画 todayPulse / nudge 保留；容器只绑定一次，重绘不累积监听 */
    sc.addEventListener('animationend', e => {
      const an = e.animationName || '', t = e.target;
      if (t && t.style && an !== 'todayPulse' && an !== 'nudge') t.style.animation = 'none';
    });
    attachDamped(sc);          /* 阻尼只绑定一次，重绘仅替换内部 SVG */
    let t = null;
    window.addEventListener('resize', () => { clearTimeout(t); t = setTimeout(render, 160); });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init);
  else init();
})();
