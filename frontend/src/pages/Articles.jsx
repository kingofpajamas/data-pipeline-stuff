import { useEffect, useState, useCallback } from 'react'
import { fetchArticles, searchArticles } from '../api'
import Section from '../components/Section'
import Spinner from '../components/Spinner'
import './Articles.css'

const SOURCES  = ['', 'detik', 'kompas', 'tempo']
const SECTIONS = ['', 'news', 'finance', 'tech', 'national', 'trending', 'regional']

export default function Articles() {
  const [articles, setArticles] = useState([])
  const [loading,  setLoading]  = useState(false)
  const [error,    setError]    = useState(null)
  const [total,    setTotal]    = useState(0)

  // Filters
  const [source,  setSource]  = useState('')
  const [section, setSection] = useState('')
  const [search,  setSearch]  = useState('')
  const [draft,   setDraft]   = useState('')   // unsubmitted search input
  const [offset,  setOffset]  = useState(0)
  const LIMIT = 20

  const load = useCallback(() => {
    setLoading(true)
    setError(null)
    const req = search
      ? searchArticles(search, source || undefined)
      : fetchArticles({ source: source || undefined, section: section || undefined, limit: LIMIT, offset })
    req
      .then(data => {
        if (search) {
          setArticles(data.articles)
          setTotal(data.count)
        } else {
          setArticles(data.articles)
          setTotal(data.count)
        }
      })
      .catch(e => setError(e.message))
      .finally(() => setLoading(false))
  }, [source, section, search, offset])

  useEffect(() => { load() }, [load])

  const handleSearch = (e) => {
    e.preventDefault()
    setSearch(draft)
    setOffset(0)
  }

  const handleFilterChange = (setter) => (e) => {
    setter(e.target.value)
    setOffset(0)
    setSearch('')
    setDraft('')
  }

  return (
    <div className="articles-page">
      {/* Controls */}
      <div className="controls">
        <form onSubmit={handleSearch} className="search-form">
          <input
            className="search-input"
            placeholder="Search articles..."
            value={draft}
            onChange={e => setDraft(e.target.value)}
          />
          <button type="submit" className="btn-primary">Search</button>
          {search && (
            <button type="button" className="btn-ghost" onClick={() => { setSearch(''); setDraft(''); setOffset(0) }}>
              Clear
            </button>
          )}
        </form>

        <div className="filters">
          <select className="select" value={source} onChange={handleFilterChange(setSource)}>
            {SOURCES.map(s => <option key={s} value={s}>{s || 'All sources'}</option>)}
          </select>
          <select className="select" value={section} onChange={handleFilterChange(setSection)}>
            {SECTIONS.map(s => <option key={s} value={s}>{s || 'All sections'}</option>)}
          </select>
        </div>
      </div>

      <Section title={`${search ? 'Search results' : 'Articles'} ${total > 0 ? `(${total})` : ''}`}>
        {loading && <Spinner />}
        {error && <div className="error">Error: {error}</div>}
        {!loading && !error && articles.length === 0 && (
          <div className="empty">No articles found.</div>
        )}
        {!loading && articles.map((a, i) => (
          <article key={i} className="article-card">
            <div className="article-meta">
              <span className="badge source">{a.source}</span>
              <span className="badge section">{a.section}</span>
              {a.length_category && <span className="badge length">{a.length_category}</span>}
              {a.ingestion_date && <span className="article-date">{a.ingestion_date}</span>}
            </div>
            <a href={a.url} target="_blank" rel="noopener noreferrer" className="article-title">
              {a.title}
            </a>
            <div className="article-footer">
              {a.author && <span className="article-author">by {a.author}</span>}
              {a.word_count && <span className="article-words">{a.word_count.toLocaleString()} words</span>}
              {a.tags?.length > 0 && (
                <div className="tags">
                  {a.tags.slice(0, 4).map((t, j) => <span key={j} className="tag">{t}</span>)}
                </div>
              )}
            </div>
          </article>
        ))}

        {/* Pagination */}
        {!search && total > LIMIT && (
          <div className="pagination">
            <button className="btn-ghost" disabled={offset === 0} onClick={() => setOffset(o => Math.max(0, o - LIMIT))}>
              ← Prev
            </button>
            <span className="page-info">{Math.floor(offset / LIMIT) + 1} / {Math.ceil(total / LIMIT)}</span>
            <button className="btn-ghost" disabled={offset + LIMIT >= total} onClick={() => setOffset(o => o + LIMIT)}>
              Next →
            </button>
          </div>
        )}
      </Section>
    </div>
  )
}
