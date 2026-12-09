import { Plus, Trash2, X } from 'lucide-react'
import type { TaskRecord } from '@/lib/api'

export interface KeywordGroup {
  terms: string[]
  operator: 'any' | 'all'
}
export function initialKeywordGroups(task?: TaskRecord): KeywordGroup[] {
  if (task?.filters.keyword_groups)
    return task.filters.keyword_groups as KeywordGroup[]
  if (task?.crawler_type !== 'search') return [{ terms: [''], operator: 'all' }]
  const groups: KeywordGroup[] = []
  for (let i = 0; i < task.targets.length; i += 20) {
    groups.push({
      terms: task.targets.slice(i, i + 20),
      operator: task.filters.keyword_operator === 'all' ? 'all' : 'any',
    })
  }
  return groups
}
export function keywordExpression(groups: KeywordGroup[], operator: string) {
  return groups
    .map((group) =>
      group.terms
        .map((term) => term.trim())
        .filter(Boolean)
        .join(group.operator === 'all' ? ' AND ' : ' OR '),
    )
    .filter(Boolean)
    .map((text) => `(${text})`)
    .join(operator === 'all' ? ' AND ' : ' OR ')
}

export function KeywordGroups({
  groups,
  operator,
  onChange,
  onOperatorChange,
}: {
  groups: KeywordGroup[]
  operator: 'any' | 'all'
  onChange: (groups: KeywordGroup[]) => void
  onOperatorChange: (operator: 'any' | 'all') => void
}) {
  function update(index: number, group: KeywordGroup) {
    onChange(groups.map((old, i) => (i === index ? group : old)))
  }
  return (
    <section className="keyword-builder" aria-label="关键词分组">
      <div className="keyword-builder-heading">
        <label>
          组间关系
          <select
            aria-label="组间关系"
            value={operator}
            onChange={(e) => onOperatorChange(e.target.value as 'any' | 'all')}
          >
            <option value="any">分别搜索各组（OR）</option>
            <option value="all">合并组内条件搜索（AND）</option>
          </select>
        </label>
        <button
          type="button"
          disabled={groups.length >= 100}
          onClick={() =>
            onChange([...groups, { terms: [''], operator: 'all' }])
          }
        >
          <Plus size={15} />
          添加关键词组
        </button>
      </div>
      {groups.map((group, index) => (
        <div key={index}>
          {index > 0 && (
            <div className="keyword-connector">
              {operator === 'all' ? 'AND' : 'OR'}
            </div>
          )}
          <fieldset className="keyword-group">
            <legend>关键词组 {index + 1}</legend>
            <div className="keyword-group-heading">
              <label>
                组内关系
                <select
                  aria-label={`第 ${index + 1} 组组内关系`}
                  value={group.operator}
                  onChange={(e) =>
                    update(index, {
                      ...group,
                      operator: e.target.value as 'any' | 'all',
                    })
                  }
                >
                  <option value="all">全部关键词（AND）</option>
                  <option value="any">任一关键词（OR）</option>
                </select>
              </label>
              <button
                type="button"
                className="icon-button danger-text"
                disabled={groups.length === 1}
                aria-label={`删除第 ${index + 1} 组`}
                onClick={() => onChange(groups.filter((_, i) => i !== index))}
              >
                <Trash2 size={16} />
              </button>
            </div>
            <div className="keyword-terms">
              {group.terms.map((term, termIndex) => (
                <div className="keyword-term" key={termIndex}>
                  {termIndex > 0 && (
                    <span>{group.operator === 'all' ? 'AND' : 'OR'}</span>
                  )}
                  <input
                    required
                    maxLength={255}
                    value={term}
                    aria-label={`第 ${index + 1} 组关键词 ${termIndex + 1}`}
                    placeholder={termIndex === 0 ? '例如 鹦鹉' : '例如 主人'}
                    onChange={(e) =>
                      update(index, {
                        ...group,
                        terms: group.terms.map((old, i) =>
                          i === termIndex ? e.target.value : old,
                        ),
                      })
                    }
                  />
                  <button
                    type="button"
                    className="icon-button"
                    disabled={group.terms.length === 1}
                    aria-label={`删除第 ${index + 1} 组关键词 ${termIndex + 1}`}
                    onClick={() =>
                      update(index, {
                        ...group,
                        terms: group.terms.filter((_, i) => i !== termIndex),
                      })
                    }
                  >
                    <X size={14} />
                  </button>
                </div>
              ))}
              <button
                type="button"
                disabled={group.terms.length >= 20}
                onClick={() =>
                  update(index, { ...group, terms: [...group.terms, ''] })
                }
              >
                <Plus size={14} />
                添加关键词
              </button>
            </div>
          </fieldset>
        </div>
      ))}
      <div className="keyword-expression">
        <span>搜索表达式预览</span>
        <code>
          {keywordExpression(groups, operator) || '填写关键词后显示搜索表达式'}
        </code>
      </div>
      <p className="muted">
        每个输入框填写一个词或短语。关键词组合用于平台搜索，平台决定匹配与返回范围。返回内容按时间、地点等条件收录，同一内容在任务中计数一次。
      </p>
    </section>
  )
}
