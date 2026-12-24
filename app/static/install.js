/* The "add book-bot to your home screen" banner, on phones only.

   iOS has no install api: a page can't open "Add to Home Screen" itself, so
   iPhones get the share-sheet steps. Android browsers fire
   beforeinstallprompt, which is kept for a real install button. Dismissing
   it sticks, and it never shows inside the installed app. */

(() => {
  const DISMISSED_KEY = "bookbot_install_dismissed";
  const banner = document.getElementById("install-banner");
  const installBtn = document.getElementById("install-btn");

  const standalone = window.matchMedia("(display-mode: standalone)").matches
    || navigator.standalone === true;
  if (standalone || localStorage.getItem(DISMISSED_KEY)) return;

  const show = () => banner.classList.remove("hidden");
  const hide = () => banner.classList.add("hidden");
  const dismiss = () => {
    localStorage.setItem(DISMISSED_KEY, "1");
    hide();
  };
  document.getElementById("install-close").addEventListener("click", dismiss);

  // iPadOS reports itself as a Mac; no Mac has a touch screen
  const ios = /iphone|ipad|ipod/i.test(navigator.userAgent)
    || (navigator.platform === "MacIntel" && navigator.maxTouchPoints > 1);
  if (ios) {
    document.getElementById("install-ios-help").classList.remove("hidden");
    show();
    return;
  }
  if (!/android/i.test(navigator.userAgent)) return;

  let offer = null;
  window.addEventListener("beforeinstallprompt", (e) => {
    e.preventDefault(); // our button instead of the browser's own bar
    offer = e;
    installBtn.classList.remove("hidden");
    show();
  });
  window.addEventListener("appinstalled", hide);
  installBtn.addEventListener("click", async () => {
    if (!offer) return;
    const asked = offer;
    offer = null; // the browser allows one prompt per event
    asked.prompt();
    const { outcome } = await asked.userChoice;
    if (outcome === "accepted") hide();
    else dismiss();
  });
})();
