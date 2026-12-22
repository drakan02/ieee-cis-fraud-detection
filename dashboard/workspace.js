"use strict";

(() => {
  const primary = [...document.querySelectorAll(".primary-nav a")];
  const navigation = document.querySelector(".section-nav");
  const pages = [...navigation.querySelectorAll("a")];
  const aliases = {"#transactions": "#tra-cuu", "#luu-luong": "#overview",
    "#hang-ra-soat": "#rui-ro", "#review": "#rui-ro"};
  const main = document.getElementById("dashboard-content");

  function present() {
    if (location.hash === "#review") document.getElementById("alert-policy").open = true;
    if (aliases[location.hash]) history.replaceState(history.state, "", aliases[location.hash]);
    let current = pages.find((page) => page.hash === location.hash);
    if (!current) {
      current = pages[0];
      history.replaceState(history.state, "", current.hash);
    }
    const group = current.dataset.section;
    const mainLink = primary.find((link) => link.dataset.section === group);
    for (const link of primary) {
      if (link === mainLink) link.setAttribute("aria-current", "location");
      else link.removeAttribute("aria-current");
    }
    const inSection = pages.filter((page) => page.dataset.section === group);
    navigation.hidden = inSection.length <= 1;
    for (const link of pages) {
      link.hidden = !inSection.includes(link);
      if (link === current) link.setAttribute("aria-current", "page");
      else link.removeAttribute("aria-current");
    }
    document.getElementById("section-name").textContent = mainLink.textContent.trim();
    document.getElementById("page-name").textContent = current.textContent.trim();
    window.scrollTo({ top: 0, behavior: "instant" });
  }

  document.querySelector(".skip-link").addEventListener("click", (event) => {
    event.preventDefault();
    main.tabIndex = -1;
    main.focus();
  });
  window.addEventListener("hashchange", present);
  present();
})();
