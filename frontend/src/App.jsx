import { useState } from 'react'
import Overview   from './pages/Overview'
import Articles   from './pages/Articles'
import './App.css'

const TABS = ['Overview', 'Articles']

export default function App() {
  const [tab, setTab] = useState('Overview')

  return (
    <div className="app">
      <header className="header">
        <div className="header-inner">
          <div className="logo">
            <span className="logo-icon">📰</span>
            <span className="logo-text">Indonesian News Pipeline</span>
          </div>
          <nav className="nav">
            {TABS.map(t => (
              <button
                key={t}
                className={`nav-btn ${tab === t ? 'active' : ''}`}
                onClick={() => setTab(t)}
              >
                {t}
              </button>
            ))}
          </nav>
        </div>
      </header>

      <main className="main">
        {tab === 'Overview' && <Overview />}
        {tab === 'Articles' && <Articles />}
      </main>
    </div>
  )
}
