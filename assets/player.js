const player = document.querySelector('video');
const play = document.querySelector('.play');

function showControls() {
  play.hidden = true;
  player.controls = true;
}

player.controls = false;
play.hidden = false;
play.addEventListener('click', () => {
  showControls();
  player.focus({ preventScroll: true });
  player.play().catch(showControls);
});
player.addEventListener('play', showControls);
player.addEventListener('error', showControls);
