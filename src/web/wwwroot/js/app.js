// The page script, loaded in <head> before Blazor starts: the theme before the first paint, the
// language cookie and the operator-name cookie the server and the profile menu read at the next load.
(function () {
  // FluentDesignTheme keeps the chosen mode in localStorage["demo-theme"] ({"mode":"dark",...}) and
  // sets body[data-theme] only once the circuit runs; without prerendering the page would flash white
  // until then, so the stored mode goes on <html> now and the CSS tokens read it from there.
  var root = document.documentElement;
  var media = window.matchMedia ? window.matchMedia('(prefers-color-scheme: dark)') : null;
  // light and dark are taken as they are; "system" (or nothing stored) follows the OS
  function resolve(mode) {
    if (mode === 'dark' || mode === 'light') {
      return mode;
    }
    return media && media.matches ? 'system-dark' : 'system-light';
  }
  var mode = null;
  try {
    var stored = window.localStorage.getItem('demo-theme');
    if (stored) {
      mode = JSON.parse(stored).mode;
    }
  } catch (e) {
    mode = null;
  }
  root.setAttribute('data-theme', resolve(mode));

  // later switches land on body[data-theme]; keep <html> in step so the page background follows
  function follow() {
    var body = document.body;
    var sync = function () {
      if (body.dataset.theme) {
        root.setAttribute('data-theme', resolve(body.dataset.theme));
      } else if (root.dataset.theme.indexOf('system') === 0) {
        root.setAttribute('data-theme', resolve(null));
      }
    };
    sync();
    new MutationObserver(sync).observe(body, { attributes: true, attributeFilter: ['data-theme'] });
    if (media && media.addEventListener) {
      media.addEventListener('change', sync);
    }
  }
  if (document.body) {
    follow();
  } else {
    document.addEventListener('DOMContentLoaded', follow);
  }
})();

window.demoWeb = {
  setLang: function (lang) {
    document.cookie = 'lang=' + encodeURIComponent(lang) + '; path=/; max-age=31536000; samesite=lax';
    document.documentElement.lang = lang;
  },
  getProfile: function () {
    var m = document.cookie.match(/(?:^|;\s*)profile=([^;]*)/);
    return m ? decodeURIComponent(m[1]) : '';
  },
  setProfile: function (name) {
    if (name) {
      document.cookie = 'profile=' + encodeURIComponent(name) + '; path=/; max-age=31536000; samesite=lax';
    } else {
      document.cookie = 'profile=; path=/; max-age=0; samesite=lax';
    }
  }
};
