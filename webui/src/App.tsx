import { useState } from 'react'
import { Toaster } from 'sonner'
import {
  EnvironmentCheck,
  isEnvChecked,
} from '@/components/env/EnvironmentCheck'
import { TaskDashboard } from '@/components/tasks/TaskDashboard'

function App() {
  const [envChecked, setEnvChecked] = useState(() => isEnvChecked())
  return (
    <>
      {!envChecked && (
        <EnvironmentCheck onCheckComplete={() => setEnvChecked(true)} />
      )}
      <TaskDashboard />
      <Toaster position="top-right" richColors closeButton />
    </>
  )
}
export default App
