// Light or dark as the system says, unless the person chose otherwise here.
var chosen = localStorage.getItem("mqdock-theme");
document.documentElement.dataset.theme = chosen || (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
