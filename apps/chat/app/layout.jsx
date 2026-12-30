import '@fontsource-variable/inter/wght.css';
import './style.css';

export const metadata = {
  title: 'Quillotana Chat · Melinka',
  robots: { index: false, follow: false },
};
export default function Layout({children}) {
  return <html lang="es-CL"><body>{children}</body></html>;
}
