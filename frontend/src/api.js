import axios from 'axios'

const client = axios.create({ baseURL: '/api/v1' })

export const fetchSources   = ()           => client.get('/sources/').then(r => r.data)
export const fetchDaily     = ()           => client.get('/stats/daily').then(r => r.data)
export const fetchSections  = ()           => client.get('/stats/sections').then(r => r.data)
export const fetchArticles  = (params)     => client.get('/articles/', { params }).then(r => r.data)
export const searchArticles = (q, source)  => client.get('/articles/search', { params: { q, source, limit: 30 } }).then(r => r.data)
