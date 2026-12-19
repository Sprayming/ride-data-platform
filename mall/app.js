/* 驰行商城前端：零依赖，只调 /api/mall 下的接口 */
(function () {
  'use strict';

  var API = '/api/mall';

  var state = {
    config: null,
    items: [],
    category: 'all',
    keyword: '',
    cart: [],
    cartProvince: '浙江',
    cartFee: 0,
    detail: null,
    detailProvince: '浙江',
    detailQty: 1,
    lastOrder: null,
    chat: {
      sessionId: 'mall-' + Date.now().toString(36) + Math.random().toString(36).slice(2, 7),
      messages: [],
      sending: false,
    },
  };

  function $(id) { return document.getElementById(id); }

  function esc(value) {
    return String(value == null ? '' : value).replace(/[&<>"']/g, function (ch) {
      return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch];
    });
  }

  function fmtMoney(value) {
    var text = Number(value || 0).toFixed(2);
    return text.replace(/0+$/, '').replace(/\.$/, '');
  }

  function fmtInt(value) {
    return Number(value || 0).toLocaleString('zh-CN');
  }

  function fmtWeight(grams) {
    var g = Number(grams || 0);
    if (g < 1000) return g + 'g';
    return Number((g / 1000).toFixed(2)) + 'kg';
  }

  function shortName(item) {
    var text = item.sub_category || item.name || '';
    return text.slice(0, 2);
  }

  function zoneLabel(zone) {
    if (zone === 'free') return '江浙沪包邮';
    if (zone === 'remote') return '偏远加价';
    return '标准运费';
  }

  var toastTimer = null;
  function toast(text) {
    var el = $('toast');
    el.textContent = text;
    el.classList.remove('hidden');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(function () { el.classList.add('hidden'); }, 2600);
  }

  async function errorText(res) {
    try {
      var data = await res.json();
      return data.detail || '请求失败（' + res.status + '）';
    } catch (err) {
      return '请求失败（' + res.status + '）';
    }
  }

  async function getJSON(url) {
    var res = await fetch(url);
    if (!res.ok) throw new Error(await errorText(res));
    return res.json();
  }

  async function postJSON(url, body) {
    var res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    if (!res.ok) throw new Error(await errorText(res));
    return res.json();
  }

  // ---------------- 价格 / 标签 ----------------

  function priceHTML(item) {
    if (item.price == null) return '<span class="price">暂无参考价</span>';
    var prefix = item.category === 'virtual' ? '<small>参考价</small>' : '';
    return '<span class="price">' + prefix + '¥' + fmtMoney(item.price) + '</span>';
  }

  function salesText(item) {
    if (item.category === 'virtual') {
      return item.sales ? '已购 ' + fmtInt(item.sales) + ' 人次' : '暂无购买记录';
    }
    return item.sales ? '已售 ' + fmtInt(item.sales) + ' 件' : '暂无销量';
  }

  function tagsHTML(item) {
    if (item.category === 'virtual') {
      return '<span class="tag tag-virtual">权益卡 · 核销后不可退</span>';
    }
    return '<span class="tag">江浙沪包邮</span><span class="tag tag-warn">偏远加价</span>';
  }

  function subText(item) {
    if (item.category === 'virtual') {
      return '虚拟权益 · 覆盖 ' + fmtInt(item.product_cnt) + ' 个商品 ID';
    }
    return item.sub_category + ' · ' + item.group +
      (item.weight_g ? ' · 净重 ' + fmtWeight(item.weight_g) : '');
  }

  // ---------------- 商品列表 ----------------

  function renderProducts() {
    var grid = $('product-grid');
    $('list-count').textContent = state.items.length ? state.items.length + ' 件商品' : '';
    $('empty-tip').classList.toggle('hidden', state.items.length > 0);

    grid.innerHTML = state.items.map(function (item) {
      var thumbClass = item.category === 'virtual' ? 'thumb thumb-virtual' : 'thumb';
      return '<article class="card" data-sku="' + esc(item.sku_id) + '">' +
        '<div class="' + thumbClass + '">' + esc(shortName(item)) + '</div>' +
        '<div class="card-body">' +
          '<h4 class="card-name">' + esc(item.name) + '</h4>' +
          '<p class="card-sub">' + esc(subText(item)) + '</p>' +
          '<div class="card-tags">' + tagsHTML(item) + '</div>' +
          '<div class="card-foot">' + priceHTML(item) +
            '<span class="sales">' + esc(salesText(item)) + '</span>' +
          '</div>' +
        '</div>' +
      '</article>';
    }).join('');

    Array.prototype.forEach.call(grid.querySelectorAll('.card'), function (card) {
      card.addEventListener('click', function () { openDetail(card.dataset.sku); });
    });
  }

  async function loadProducts() {
    var url = API + '/products?category=' + encodeURIComponent(state.category) +
      '&q=' + encodeURIComponent(state.keyword) + '&limit=120';
    try {
      var data = await getJSON(url);
      state.items = data.items || [];
      renderProducts();
    } catch (err) {
      toast('商品加载失败：' + err.message);
    }
  }

  function provinceOptions(selected) {
    var list = (state.config && state.config.provinces) || ['浙江', '上海', '江苏', '新疆'];
    return list.map(function (p) {
      return '<option value="' + esc(p) + '"' + (p === selected ? ' selected' : '') + '>' + esc(p) + '</option>';
    }).join('');
  }

  // ---------------- 抽屉 ----------------

  function openDrawer(which) {
    closeDrawers();
    var drawer = which === 'cart' ? $('cart-drawer') : $('detail-drawer');
    drawer.classList.add('open');
    drawer.setAttribute('aria-hidden', 'false');
    $('mask').classList.remove('hidden');
  }

  function closeDrawers() {
    Array.prototype.forEach.call(document.querySelectorAll('.drawer'), function (drawer) {
      drawer.classList.remove('open');
      drawer.setAttribute('aria-hidden', 'true');
    });
    $('mask').classList.add('hidden');
  }

  // ---------------- 商品详情 ----------------

  function openDetail(skuId) {
    var item = state.items.filter(function (row) { return row.sku_id === skuId; })[0];
    if (!item) return;
    state.detail = item;
    state.detailQty = 1;
    renderDetail();
    openDrawer('detail');
  }

  function renderDetail() {
    var item = state.detail;
    if (!item) return;
    var isVirtual = item.category === 'virtual';
    var thumbClass = isVirtual ? 'thumb thumb-virtual' : 'thumb';

    var body = '<div class="detail-hero">' +
      '<div class="' + thumbClass + '">' + esc(shortName(item)) + '</div>' +
      '<div>' +
        '<h4>' + esc(item.name) + '</h4>' +
        '<p class="card-sub">' + esc(isVirtual ? '虚拟权益' : item.sub_category + ' · ' + item.group) + '</p>' +
        priceHTML(item) +
      '</div>' +
    '</div>' +
    '<div class="detail-block">' +
      '<div class="detail-row"><span>' + (isVirtual ? '已购人次' : '累计销量') + '</span><span>' +
        (item.sales ? fmtInt(item.sales) + (isVirtual ? ' 人次' : ' 件') : '暂无') + '</span></div>' +
      (isVirtual
        ? '<div class="detail-row"><span>覆盖商品 ID</span><span>' + fmtInt(item.product_cnt) + ' 个</span></div>'
        : '<div class="detail-row"><span>净重</span><span>' + fmtWeight(item.weight_g) + '</span></div>') +
      '<div class="detail-row"><span>物流</span><span>' + (item.need_logistics ? '快递发货' : '无需物流') + '</span></div>' +
      '<div class="detail-row"><span>售后</span><span>' +
        (isVirtual ? '核销后不可退' : '七天无理由，运费不退') + '</span></div>' +
    '</div>';

    if (isVirtual) {
      body += '<div class="detail-block">' +
        '<div class="freight-box">权益卡不需要物流，购买后在「我的-卡券」核销使用；核销后不支持退款。</div>' +
        '<button class="primary-btn" type="button" disabled>权益卡请在城市端购买</button>' +
      '</div>';
    } else {
      body += '<div class="detail-block">' +
        '<label class="field-line">试算运费 · 收货省份' +
          '<select id="detail-province">' + provinceOptions(state.detailProvince) + '</select>' +
        '</label>' +
        '<div class="detail-row"><span>数量</span>' +
          '<span class="qty">' +
            '<button type="button" data-qty="-1">-</button>' +
            '<span id="detail-qty">' + state.detailQty + '</span>' +
            '<button type="button" data-qty="1">+</button>' +
          '</span>' +
        '</div>' +
        '<div class="freight-box" id="detail-freight">正在试算运费…</div>' +
        '<button class="primary-btn" type="button" id="detail-add">加入购物车</button>' +
        '<p class="muted small">运费按收货省份与总重计算，下单时以购物车为准。</p>' +
      '</div>';
    }

    $('detail-body').innerHTML = body;

    if (isVirtual) return;

    $('detail-province').addEventListener('change', function (e) {
      state.detailProvince = e.target.value;
      calcDetailFreight();
    });
    Array.prototype.forEach.call($('detail-body').querySelectorAll('[data-qty]'), function (btn) {
      btn.addEventListener('click', function () {
        var delta = Number(btn.dataset.qty);
        state.detailQty = Math.min(99, Math.max(1, state.detailQty + delta));
        $('detail-qty').textContent = state.detailQty;
        calcDetailFreight();
      });
    });
    $('detail-add').addEventListener('click', addCurrentToCart);

    calcDetailFreight();
  }

  async function calcDetailFreight() {
    var item = state.detail;
    var box = $('detail-freight');
    if (!item || !box) return;
    box.textContent = '正在试算运费…';
    try {
      var data = await getJSON(API + '/freight?province=' + encodeURIComponent(state.detailProvince) +
        '&weight_g=' + item.weight_g + '&qty=' + state.detailQty);
      box.innerHTML = '<strong>' + esc(zoneLabel(data.zone)) + '</strong> · 总重 ' +
        esc(fmtWeight(data.weight_g)) + ' · 运费 ¥' + esc(fmtMoney(data.fee)) +
        (data.fee > 0 ? '（' + esc(data.province) + '按' + esc(zoneLabel(data.zone)) + '计算）' : '（' + esc(data.province) + '包邮）');
    } catch (err) {
      box.textContent = '运费试算失败：' + err.message;
    }
  }

  function addCurrentToCart() {
    var item = state.detail;
    if (!item || item.category === 'virtual') return;
    var line = state.cart.filter(function (row) { return row.sku_id === item.sku_id; })[0];
    if (line) {
      line.qty = Math.min(99, line.qty + state.detailQty);
    } else {
      state.cart.push({
        sku_id: item.sku_id,
        name: item.name,
        sub_category: item.sub_category,
        price: Number(item.price || 0),
        weight_g: Number(item.weight_g || 0),
        qty: state.detailQty,
      });
    }
    state.cartProvince = state.detailProvince;
    if ($('cart-province')) $('cart-province').value = state.cartProvince;
    // 刚下过单时购物车里还挂着成功卡片，继续加购要把表单切回来
    $('order-success').classList.add('hidden');
    $('order-form').classList.remove('hidden');
    $('cart-totals').classList.remove('hidden');
    renderCart();
    closeDrawers();
    toast('已加入购物车');
  }

  // ---------------- 购物车 ----------------

  function renderCart() {
    var box = $('cart-items');
    $('cart-empty').classList.toggle('hidden', state.cart.length > 0);

    box.innerHTML = state.cart.map(function (line, idx) {
      return '<div class="cart-item">' +
        '<div>' +
          '<h5>' + esc(line.name) + '</h5>' +
          '<p class="muted">' + esc(line.sub_category) + ' · 净重 ' + esc(fmtWeight(line.weight_g)) + '</p>' +
          '<span class="qty">' +
            '<button type="button" data-act="dec" data-idx="' + idx + '">-</button>' +
            '<span>' + line.qty + '</span>' +
            '<button type="button" data-act="inc" data-idx="' + idx + '">+</button>' +
          '</span>' +
        '</div>' +
        '<div class="cart-item-side">' +
          '<span class="price">¥' + fmtMoney(line.price * line.qty) + '</span>' +
          '<button class="del-btn" type="button" data-act="del" data-idx="' + idx + '">删除</button>' +
        '</div>' +
      '</div>';
    }).join('');

    var count = state.cart.reduce(function (sum, line) { return sum + line.qty; }, 0);
    var badge = $('cart-badge');
    badge.textContent = count;
    badge.classList.toggle('hidden', count === 0);

    updateTotals();
  }

  async function updateTotals() {
    var goods = state.cart.reduce(function (sum, line) { return sum + line.price * line.qty; }, 0);
    var weight = state.cart.reduce(function (sum, line) { return sum + line.weight_g * line.qty; }, 0);

    $('cart-goods').textContent = '¥' + fmtMoney(goods);
    $('cart-weight').textContent = state.cart.length
      ? '总重 ' + fmtWeight(weight) + '，运费按收货省份与总重计算'
      : '';

    if (!state.cart.length) {
      state.cartFee = 0;
      $('cart-freight').textContent = '¥0';
      $('cart-freight-zone').textContent = '';
      $('cart-payable').textContent = '¥0';
      return;
    }

    $('cart-freight').textContent = '计算中…';
    try {
      var data = await getJSON(API + '/freight?province=' + encodeURIComponent(state.cartProvince) +
        '&weight_g=' + weight + '&qty=1');
      state.cartFee = Number(data.fee || 0);
      $('cart-freight').textContent = '¥' + fmtMoney(data.fee);
      $('cart-freight-zone').textContent = zoneLabel(data.zone);
      $('cart-payable').textContent = '¥' + fmtMoney(goods + state.cartFee);
    } catch (err) {
      state.cartFee = 0;
      $('cart-freight').textContent = '试算失败';
      $('cart-freight-zone').textContent = '';
      $('cart-payable').textContent = '¥' + fmtMoney(goods);
    }
  }

  function onCartClick(event) {
    var btn = event.target.closest('button[data-act]');
    if (!btn) return;
    var idx = Number(btn.dataset.idx);
    var line = state.cart[idx];
    if (!line) return;

    if (btn.dataset.act === 'inc') line.qty = Math.min(99, line.qty + 1);
    if (btn.dataset.act === 'dec') line.qty = Math.max(1, line.qty - 1);
    if (btn.dataset.act === 'del') state.cart.splice(idx, 1);
    renderCart();
  }

  async function submitOrder(event) {
    event.preventDefault();
    if (!state.cart.length) {
      toast('购物车是空的，请先选择商品');
      return;
    }

    var payload = {
      buyer_name: $('cart-buyer').value.trim(),
      phone: $('cart-phone').value.trim(),
      province: $('cart-province').value,
      city: $('cart-city').value.trim(),
      items: state.cart.map(function (line) { return { sku_id: line.sku_id, qty: line.qty }; }),
    };
    if (!payload.buyer_name) { toast('请填写收货人'); return; }
    if (!payload.phone) { toast('请填写手机号'); return; }

    var btn = $('submit-order');
    btn.disabled = true;
    btn.textContent = '提交中…';
    try {
      var order = await postJSON(API + '/orders', payload);
      state.lastOrder = order;
      state.cart = [];
      renderCart();

      $('order-form').classList.add('hidden');
      $('cart-totals').classList.add('hidden');
      $('cart-empty').classList.add('hidden');
      $('order-success').classList.remove('hidden');
      $('order-id').textContent = order.order_id;
      $('order-status').textContent = order.status;
      $('order-freight').textContent = '¥' + fmtMoney(order.freight) +
        (order.freight_zone === 'free' ? '（江浙沪包邮）' : '');
      $('order-payable').textContent = '¥' + fmtMoney(order.payable);
      toast('下单成功');
    } catch (err) {
      toast(err.message);
    } finally {
      btn.disabled = false;
      btn.textContent = '提交订单';
    }
  }

  // ---------------- 客服 ----------------

  function chatScrollToBottom() {
    var box = $('chat-messages');
    box.scrollTop = box.scrollHeight;
  }

  function renderChatMessage(msg) {
    var wrap = document.createElement('div');
    wrap.className = 'msg ' + (msg.role === 'buyer' ? 'msg-buyer' : msg.role === 'error' ? 'msg-error' : 'msg-agent');

    var bubble = document.createElement('div');
    bubble.className = 'bubble';
    bubble.textContent = msg.text;
    wrap.appendChild(bubble);

    if (msg.citation) {
      var cite = document.createElement('p');
      cite.className = 'citation';
      cite.textContent = '依据：' + msg.citation;
      bubble.appendChild(cite);
    }

    if (msg.retry) {
      var retry = document.createElement('button');
      retry.type = 'button';
      retry.className = 'retry-btn';
      retry.textContent = '重试';
      retry.addEventListener('click', function () {
        var idx = state.chat.messages.indexOf(msg);
        if (idx >= 0) state.chat.messages.splice(idx, 1);
        wrap.remove();
        sendChat(msg.retry, false);
      });
      bubble.appendChild(retry);
    }

    $('chat-messages').appendChild(wrap);
    chatScrollToBottom();
  }

  function openChat() {
    $('chat-panel').classList.remove('hidden');
    $('chat-dot').classList.add('hidden');
    $('chat-input').focus();
    chatScrollToBottom();
  }

  function closeChat() {
    $('chat-panel').classList.add('hidden');
  }

  async function sendChat(text, echo) {
    var message = String(text || '').trim();
    if (!message || state.chat.sending) return;

    if (echo !== false) {
      var userMsg = { role: 'buyer', text: message };
      state.chat.messages.push(userMsg);
      renderChatMessage(userMsg);
    }

    state.chat.sending = true;
    try {
      var data = await postJSON(API + '/chat', {
        session_id: state.chat.sessionId,
        user_message: message,
        buyer_name: $('cart-buyer').value.trim() || null,
      });
      var citation = (data.citations && data.citations[0] && data.citations[0].source_title) || '';
      var agentMsg = { role: 'agent', text: data.answer || '客服没有返回内容，请换个问法。', citation: citation };
      state.chat.messages.push(agentMsg);
      renderChatMessage(agentMsg);
      if ($('chat-panel').classList.contains('hidden')) $('chat-dot').classList.remove('hidden');
    } catch (err) {
      var errorMsg = {
        role: 'error',
        text: err.message || '客服暂时联系不上，请稍后重试。',
        retry: message,
      };
      state.chat.messages.push(errorMsg);
      renderChatMessage(errorMsg);
      if ($('chat-panel').classList.contains('hidden')) $('chat-dot').classList.remove('hidden');
    } finally {
      state.chat.sending = false;
    }
  }

  // ---------------- 配置 ----------------

  async function loadConfig() {
    try {
      var cfg = await getJSON(API + '/config');
      state.config = cfg;
      $('stat-sku').textContent = cfg.sku_count ? cfg.sku_count.total : '107';
      $('cart-province').innerHTML = provinceOptions(state.cartProvince);
      $('chat-status').textContent = cfg.agent && cfg.agent.available
        ? '售后客服在线，可直接提问'
        : '客服服务未启动（8000 端口），发送后会提示稍后重试';
    } catch (err) {
      toast('商城配置加载失败：' + err.message);
    }
  }

  // ---------------- 事件绑定 ----------------

  function bindEvents() {
    $('cart-btn').addEventListener('click', function () { renderCart(); openDrawer('cart'); });
    $('mask').addEventListener('click', closeDrawers);
    Array.prototype.forEach.call(document.querySelectorAll('[data-close]'), function (btn) {
      btn.addEventListener('click', closeDrawers);
    });
    $('cart-items').addEventListener('click', onCartClick);
    $('cart-province').addEventListener('change', function (e) {
      state.cartProvince = e.target.value;
      updateTotals();
    });
    $('order-form').addEventListener('submit', submitOrder);
    $('order-again').addEventListener('click', function () {
      $('order-success').classList.add('hidden');
      $('order-form').classList.remove('hidden');
      $('cart-totals').classList.remove('hidden');
      renderCart();
      closeDrawers();
    });
    $('order-support').addEventListener('click', function () {
      closeDrawers();
      openChat();
      if (state.lastOrder) $('chat-input').value = '订单 ' + state.lastOrder.order_id + ' 什么时候发货？';
    });

    $('chat-fab').addEventListener('click', function () {
      if ($('chat-panel').classList.contains('hidden')) openChat(); else closeChat();
    });
    $('chat-close').addEventListener('click', closeChat);
    Array.prototype.forEach.call($('chat-quick').querySelectorAll('button'), function (btn) {
      btn.addEventListener('click', function () { sendChat(btn.textContent); });
    });
    $('chat-form').addEventListener('submit', function (e) {
      e.preventDefault();
      var input = $('chat-input');
      var text = input.value;
      input.value = '';
      sendChat(text);
    });

    Array.prototype.forEach.call(document.querySelectorAll('.chip'), function (chip) {
      chip.addEventListener('click', function () {
        Array.prototype.forEach.call(document.querySelectorAll('.chip'), function (other) {
          other.classList.toggle('active', other === chip);
        });
        state.category = chip.dataset.category;
        $('list-title').textContent = state.category === 'all' ? '全部商品' : state.category;
        loadProducts();
      });
    });

    var searchTimer = null;
    $('search-input').addEventListener('input', function (e) {
      clearTimeout(searchTimer);
      var value = e.target.value.trim();
      searchTimer = setTimeout(function () {
        state.keyword = value;
        loadProducts();
      }, 260);
    });
  }

  async function init() {
    bindEvents();
    await loadConfig();
    await loadProducts();
    renderCart();
    $('chat-dot').classList.remove('hidden');
  }

  document.addEventListener('DOMContentLoaded', init);
})();
