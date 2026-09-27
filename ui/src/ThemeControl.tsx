import { useEffect, useState } from 'react';
import Icon from './Icon';
type Preference = 'light' | 'dark' | 'system';
const preference = (value: string | null | undefined): Preference => value === 'light' || value === 'dark' ? value : 'system';
export default function ThemeControl() {
  const [choice, setChoice] = useState<Preference>(() => preference(document.documentElement.dataset.themePreference));
  const [temporary, setTemporary] = useState(false);
  useEffect(() => {
    const system = window.matchMedia('(prefers-color-scheme: dark)');
    const apply = () => {
      const resolved = choice === 'system' ? (system.matches ? 'dark' : 'light') : choice;
      document.documentElement.dataset.theme = resolved;
      document.documentElement.dataset.themePreference = choice;
      document.documentElement.style.colorScheme = resolved;
      document.querySelector('meta[name="theme-color"]')?.setAttribute('content', resolved === 'dark' ? '#1B1D29' : '#F6F6F9');
    };
    apply();
    system.addEventListener('change', apply);
    return () => system.removeEventListener('change', apply);
  }, [choice]);
  useEffect(() => {
    const sync = (event: StorageEvent) => {
      if (event.key === 'stratum-theme' || event.key === null) { setChoice(preference(event.newValue)); setTemporary(false); }
    };
    window.addEventListener('storage', sync);
    return () => window.removeEventListener('storage', sync);
  }, []);
  function choose(value: string) {
    const next = preference(value);
    setChoice(next);
    try { localStorage.setItem('stratum-theme', next); setTemporary(false); }
    catch { setTemporary(true); }
  }
  return <div className="theme-control">
    <label htmlFor="theme-choice"><Icon name="theme"/><span>Theme</span></label>
    <select id="theme-choice" aria-label="Theme" value={choice} onChange={event => choose(event.target.value)} aria-describedby={temporary ? 'theme-temporary' : undefined}>
      <option value="system">System</option><option value="light">Light</option><option value="dark">Dark</option>
    </select>
    {temporary && <small id="theme-temporary" role="status">This tab only</small>}
  </div>;
}
