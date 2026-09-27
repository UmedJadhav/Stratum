// Shared, decorative geometry only. Labels carry every control's meaning.
export type IconName = 'overview' | 'search' | 'walkthrough' | 'storage' | 'activity' | 'internals' | 'replication' | 'refresh' | 'info' | 'arrow' | 'theme';
const paths: Record<IconName, string> = {
  overview: 'M3 3h6v6H3z M15 3h6v6h-6z M3 15h6v6H3z M15 15h6v6h-6z',
  search: 'M10.5 3a7.5 7.5 0 1 0 0 15 7.5 7.5 0 0 0 0-15 M16 16l5 5',
  walkthrough: 'M4 5h4 M4 12h4 M4 19h4 M12 5h8 M12 12h8 M12 19h8',
  storage: 'M3 6l9-4 9 4-9 4z M3 12l9 4 9-4 M3 18l9 4 9-4',
  activity: 'M2 12h4l3-8 6 16 3-8h4',
  internals: 'M8 4L2 12l6 8 M16 4l6 8-6 8 M14 3l-4 18',
  replication: 'M9 6H5v12h4 M15 6h4v12h-4 M9 3h6v6H9z M9 15h6v6H9z',
  refresh: 'M20 7a9 9 0 1 0 1 9 M20 2v5h-5',
  info: 'M12 2a10 10 0 1 0 0 20 10 10 0 0 0 0-20 M12 11v6 M12 7h.01',
  arrow: 'M5 12h14 M13 6l6 6-6 6',
  theme: 'M12 2a10 10 0 1 0 0 20 10 10 0 0 0 0-20 M12 2v20',
};
export default function Icon({ name }: { name: IconName }) {
  return <svg className="ui-icon" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true" focusable="false"><path d={paths[name]}/></svg>;
}
