import { useEffect, useId, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { MapPin, X } from 'lucide-react'
import api from '@/lib/api'

export interface CityChoice {
  name: string
  code?: string
  province?: string
}
export function CitySelect({
  initial,
  onChange,
}: {
  initial?: CityChoice
  onChange: (city?: CityChoice) => void
}) {
  const [query, setQuery] = useState(initial?.name || '')
  const [selection, setSelection] = useState(initial)
  const [search, setSearch] = useState(query)
  const [open, setOpen] = useState(false)
  const [active, setActive] = useState(-1)
  const input = useRef<HTMLInputElement>(null)
  const list = useRef<HTMLDivElement>(null)
  const id = useId()
  useEffect(() => {
    const timer = setTimeout(() => setSearch(query.trim()), 200)
    return () => clearTimeout(timer)
  }, [query])
  useEffect(() => {
    input.current?.setCustomValidity(
      query.trim() && !selection
        ? '请从下拉框选择城市，或选择使用自定义地点'
        : '',
    )
  }, [query, selection])
  const cities = useQuery({
    queryKey: ['city-options', search],
    queryFn: async ({ signal }) =>
      (
        await api.get<CityChoice[]>('/config/cities', {
          params: { q: search },
          signal,
        })
      ).data,
    enabled: open,
    staleTime: 300000,
  })
  useEffect(() => {
    if (open) list.current?.scrollIntoView({ block: 'nearest' })
  }, [open, search, cities.data])
  useEffect(() => {
    if (open && active >= 0)
      document
        .getElementById(`${id}-${active}`)
        ?.scrollIntoView({ block: 'nearest' })
  }, [open, active, id])
  const settled = search === query.trim()
  const rows = settled ? cities.data || [] : []
  const choices: CityChoice[] = [...rows]
  if (query.trim() && !rows.some((city) => city.name === query.trim()))
    choices.push({ name: query.trim() })
  function select(city: CityChoice) {
    setSelection(city)
    setQuery(city.name)
    onChange(city)
    setOpen(false)
    setActive(-1)
  }
  return (
    <div
      className="city-select"
      onBlur={(e) => {
        if (!e.currentTarget.contains(e.relatedTarget)) setOpen(false)
      }}
    >
      <label htmlFor={id}>城市 / 地点</label>
      <div className="city-input">
        <MapPin size={16} />
        <input
          ref={input}
          id={id}
          role="combobox"
          aria-autocomplete="list"
          aria-expanded={open}
          aria-controls={id + '-options'}
          aria-activedescendant={
            open && active >= 0 && active < choices.length
              ? `${id}-${active}`
              : undefined
          }
          value={query}
          autoComplete="off"
          maxLength={80}
          placeholder="输入城市名称搜索，如佛山"
          onFocus={() => setOpen(true)}
          onChange={(e) => {
            setQuery(e.target.value)
            setSelection(undefined)
            onChange(undefined)
            setOpen(true)
            setActive(-1)
          }}
          onKeyDown={(e) => {
            if (e.key === 'Escape') {
              e.preventDefault()
              e.stopPropagation()
              setOpen(false)
            }
            if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
              e.preventDefault()
              setOpen(true)
              setActive((i) =>
                e.key === 'ArrowDown'
                  ? Math.min(i + 1, choices.length - 1)
                  : Math.max(i - 1, 0),
              )
            }
            if (e.key === 'Enter' && open) {
              e.preventDefault()
              if (active >= 0 && choices[active]) select(choices[active])
            }
          }}
        />
        {query && (
          <button
            type="button"
            className="icon-button"
            aria-label="清除城市或地点"
            onClick={() => {
              setQuery('')
              setSelection(undefined)
              onChange(undefined)
              setActive(-1)
              input.current?.focus()
            }}
          >
            <X size={14} />
          </button>
        )}
      </div>
      {open && (
        <div
          ref={list}
          className="city-options"
          id={id + '-options'}
          role="listbox"
          aria-label="城市搜索结果"
        >
          {(!settled || cities.isPending) && <p role="status">正在搜索城市…</p>}
          {cities.isError && (
            <p role="alert">
              城市目录加载失败
              <button type="button" onClick={() => void cities.refetch()}>
                重试
              </button>
            </p>
          )}
          {choices.map((city, index) => (
            <button
              type="button"
              role="option"
              id={`${id}-${index}`}
              key={city.code || 'custom'}
              aria-selected={active === index}
              tabIndex={-1}
              onMouseDown={(e) => e.preventDefault()}
              onMouseEnter={() => setActive(index)}
              onClick={() => select(city)}
            >
              <span>
                {city.code ? city.name : `使用自定义地点「${city.name}」`}
              </span>
              <small>{city.province || '按地点文字匹配'}</small>
            </button>
          ))}
        </div>
      )}
      {selection && (
        <small className="city-selected">
          已选择{' '}
          {selection.province && selection.province !== selection.name
            ? selection.province + ' · '
            : ''}
          {selection.name}
        </small>
      )}
    </div>
  )
}
