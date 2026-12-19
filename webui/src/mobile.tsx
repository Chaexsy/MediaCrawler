import { createRoot } from 'react-dom/client'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MobileVerification } from './components/tasks/MobileVerification'
import './index.css'
import './components/tasks/tasks.css'

createRoot(document.getElementById('root')!).render(
  <QueryClientProvider client={new QueryClient()}>
    <MobileVerification />
  </QueryClientProvider>,
)
