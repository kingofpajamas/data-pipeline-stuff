import './Section.css'

export default function Section({ title, children }) {
  return (
    <div className="section-card">
      <h2 className="section-title">{title}</h2>
      <div className="section-body">{children}</div>
    </div>
  )
}
