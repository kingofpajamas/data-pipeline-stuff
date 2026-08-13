import { useEffect, useState } from 'react'
import {
  BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, Legend, ResponsiveContainer,
  PieChart, Pie, Cell,
} from 'recharts'
import { fetchSources, fetchDaily, fetchSections } from '../api'
import StatCard  from '../components/StatCard'
import Section   from '../components/Section'
import Spinner   from '../components/Spinner'
import './Overview.css'

const SOURCE_COLORS = { detik: '#3b82f6', kompas: '#10b981', tempo: '#f59e0b' }
const PIE_COLORS    = ['#3b82f6', '#10b981', '#f59e0b', '#8b5cf6', '#ef4444']

export default function Overview() {
  const [sources,  setSources]  = useState([])
  const [daily,    setDaily]    = useState([])
  const [sections, setSections] = useState([])
  const [loading,  setLoading]  = useState(true)
  const [error,    setError]    = useState(null)

  useEffect(() => {
    Promise.all([fetchSources(), fetchDaily(), fetchSections()])
      .then(([s, d, sec]) => { setSources(s); setDaily(d); setSections(sec) })
      .catch(e => setError(e.message))
      .finally(() => setLoading(false))
  }, [])

  if (loading) return <Spinner />
  if (error)   return <div className="error">Error: {error}</div>

  const totalArticles = sources.reduce((s, r) => s + r.article_count, 0)
  const totalSources  = sources.length
  const latestDate    = sources.reduce((latest, s) => s.latest_date > latest ? s.latest_date : latest, '')
  const avgWords      = sources.length
    ? Math.round(sources.reduce((s, r) => s + (r.avg_word_count || 0), 0) / sources.length)
    : 0

  // Pivot daily data for grouped bar chart: [{date, detik, kompas, tempo}]
  const dailyPivot = Object.values(
    daily.reduce((acc, row) => {
      if (!acc[row.ingestion_date]) acc[row.ingestion_date] = { date: row.ingestion_date }
      acc[row.ingestion_date][row.source] = row.article_count
      return acc
    }, {})
  ).sort((a, b) => a.date.localeCompare(b.date))

  // Section pie chart data
  const sectionTotals = Object.entries(
    sections.reduce((acc, r) => { acc[r.section] = (acc[r.section] || 0) + r.article_count; return acc }, {})
  ).map(([name, value]) => ({ name, value }))

  return (
    <div className="overview">
      {/* KPI cards */}
      <div className="stat-grid">
        <StatCard label="Total Articles"  value={totalArticles.toLocaleString()} icon="📄" />
        <StatCard label="Active Sources"  value={totalSources}                    icon="🗞️" />
        <StatCard label="Latest Run"      value={latestDate || '—'}              icon="📅" />
        <StatCard label="Avg Word Count"  value={avgWords.toLocaleString()}       icon="✍️" />
      </div>

      {/* Articles per run (bar chart) */}
      <Section title="Articles per Pipeline Run">
        <ResponsiveContainer width="100%" height={280}>
          <BarChart data={dailyPivot} margin={{ top: 10, right: 20, left: 0, bottom: 0 }}>
            <CartesianGrid strokeDasharray="3 3" stroke="#2d3148" />
            <XAxis dataKey="date" tick={{ fill: '#94a3b8', fontSize: 12 }} />
            <YAxis tick={{ fill: '#94a3b8', fontSize: 12 }} />
            <Tooltip
              contentStyle={{ background: '#1a1d27', border: '1px solid #2d3148', borderRadius: 8 }}
              labelStyle={{ color: '#fff' }}
            />
            <Legend wrapperStyle={{ color: '#94a3b8' }} />
            {Object.keys(SOURCE_COLORS).map(src => (
              <Bar key={src} dataKey={src} stackId="a" fill={SOURCE_COLORS[src]} radius={[2, 2, 0, 0]} />
            ))}
          </BarChart>
        </ResponsiveContainer>
      </Section>

      <div className="two-col">
        {/* Source summary table */}
        <Section title="Source Summary">
          <table className="data-table">
            <thead>
              <tr><th>Source</th><th>Articles</th><th>Avg Words</th><th>Latest Run</th></tr>
            </thead>
            <tbody>
              {sources.map(s => (
                <tr key={s.source}>
                  <td><span className="source-badge" style={{ background: SOURCE_COLORS[s.source] || '#555' }}>{s.source}</span></td>
                  <td>{s.article_count.toLocaleString()}</td>
                  <td>{Math.round(s.avg_word_count || 0).toLocaleString()}</td>
                  <td>{s.latest_date}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </Section>

        {/* Section breakdown pie */}
        <Section title="Section Breakdown">
          <ResponsiveContainer width="100%" height={220}>
            <PieChart>
              <Pie data={sectionTotals} dataKey="value" nameKey="name" cx="50%" cy="50%"
                   outerRadius={80} label={({ name, percent }) => `${name} ${(percent * 100).toFixed(0)}%`}
                   labelLine={{ stroke: '#94a3b8' }}>
                {sectionTotals.map((_, i) => (
                  <Cell key={i} fill={PIE_COLORS[i % PIE_COLORS.length]} />
                ))}
              </Pie>
              <Tooltip
                contentStyle={{ background: '#1a1d27', border: '1px solid #2d3148', borderRadius: 8 }}
                formatter={(v) => [v.toLocaleString(), 'articles']}
              />
            </PieChart>
          </ResponsiveContainer>
        </Section>
      </div>
    </div>
  )
}
